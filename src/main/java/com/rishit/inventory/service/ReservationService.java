package com.rishit.inventory.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rishit.inventory.config.AppProperties;
import com.rishit.inventory.events.*;
import com.rishit.inventory.exception.StalePlanException;
import com.rishit.inventory.messaging.IncomingEvent;
import com.rishit.inventory.repository.BulkOps;
import com.rishit.inventory.repository.BulkOps.AcceptedLine;
import com.rishit.inventory.repository.BulkOps.OutboxRow;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;

/**
 * Batch reservation and release.
 *
 * <h2>Transaction shape</h2>
 * Everything below happens in ONE transaction, in this order:
 *
 * <ol>
 *   <li>read watermarks + stock snapshot  (no locks on hot rows)</li>
 *   <li>plan allocation                   (pure CPU, no database at all)</li>
 *   <li>insert reservations               (no conflict with other threads)</li>
 *   <li>insert outbox rows                (append-only, no conflict)</li>
 *   <li>guarded stock UPDATE              (&lt;-- the only hot-row lock)</li>
 *   <li>advance watermarks                (one row per partition)</li>
 * </ol>
 *
 * <p>Step 5 is deliberately last. Postgres holds a row lock until commit, so the
 * window during which this transaction blocks another thread is the time between
 * step 5 and COMMIT -- microseconds -- rather than the whole batch. Combined
 * with bucket affinity in {@link StockPlanner}, which makes two threads rarely
 * want the same row in the first place, the hot-row serialisation that capped
 * the old version disappears.
 *
 * <h2>Round trips</h2>
 * Six statements per batch, regardless of batch size. The previous version was
 * O(orders) once stock ran low: 3 SKIP LOCKED probes plus a blocking read for
 * every unsatisfiable order.
 */
@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private final BulkOps bulk;
    private final ObjectMapper objectMapper;
    private final AppProperties props;
    private final MeterRegistry meters;

    public ReservationService(BulkOps bulk,
                              ObjectMapper objectMapper,
                              AppProperties props,
                              MeterRegistry meters) {
        this.bulk = bulk;
        this.objectMapper = objectMapper;
        this.props = props;
        this.meters = meters;
    }

    // ==================================================================
    // order.created
    // ==================================================================

    /**
     * @param affinity preferred starting bucket for this consumer thread,
     *                 normally derived from the Kafka partition it owns
     * @throws StalePlanException if the plan lost a race; caller should retry
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void handleOrderBatch(String topic, String group,
                                 List<IncomingEvent> events, int affinity) {

        Timer.Sample sample = Timer.start(meters);

        // ---- 1. deduplicate against durable watermarks -----------------
        List<IncomingEvent> fresh = dropReplayed(topic, group, events);
        if (fresh.isEmpty()) {
            return;
        }

        // ---- 2. parse and group ---------------------------------------
        Map<String, List<OrderCreatedPayload.Item>> orders = new LinkedHashMap<>();
        Set<String> skus = new HashSet<>();

        for (IncomingEvent in : fresh) {
            OrderCreatedPayload payload = objectMapper.convertValue(
                    in.envelope().payload(), OrderCreatedPayload.class);

            if (payload.items() == null || payload.items().isEmpty()) {
                throw new IllegalArgumentException(
                        "order.created has no items: " + in.envelope().aggregateId());
            }
            // Last write wins on a duplicated aggregate_id within one batch;
            // the (order_id, sku) constraint makes this harmless either way.
            orders.put(in.envelope().aggregateId(), payload.items());
            payload.items().forEach(i -> skus.add(i.sku()));
        }

        // ---- 3. plan against an unlocked snapshot ----------------------
        Map<String, Map<Short, Integer>> availability = bulk.readAvailability(skus);
        StockPlanner.Plan plan = StockPlanner.plan(orders, availability, affinity);

        // ---- 4. insert reservations; the DB tells us which are new -----
        List<AcceptedLine> accepted = bulk.insertReservations(plan.lines());

        // A line that came back rejected is a replay we have already honoured.
        // Its stock was decremented on the original pass, so it must NOT be
        // decremented again -- deltas are built from `accepted`, never `plan`.
        Set<String> acceptedKeys = new HashSet<>();
        for (AcceptedLine a : accepted) {
            acceptedKeys.add(a.orderId() + '\u0000' + a.sku());
        }

        int replayed = plan.lines().size() - accepted.size();
        if (replayed > 0) {
            meters.counter("inventory.duplicates", "level", "reservation").increment(replayed);
        }

        // ---- 5. emit outcomes ------------------------------------------
        List<OutboxRow> outbox = new ArrayList<>(orders.size());
        int reserved = 0;

        for (Map.Entry<String, List<StockPlanner.PlannedLine>> e : plan.satisfied().entrySet()) {
            String orderId = e.getKey();

            boolean allNew = e.getValue().stream()
                    .allMatch(l -> acceptedKeys.contains(l.orderId() + '\u0000' + l.sku()));
            if (!allNew) {
                // Fully or partly replayed: the original pass already published
                // the outcome, so republishing would double-notify downstream.
                continue;
            }

            List<InventoryReservedPayload.Line> confirmed = e.getValue().stream()
                    .map(l -> new InventoryReservedPayload.Line(
                            l.sku(), l.quantity(), l.bucketId()))
                    .toList();

            outbox.add(row(EventType.INVENTORY_RESERVED, orderId,
                    new InventoryReservedPayload(confirmed)));
            reserved++;
        }

        for (Map.Entry<String, String> e : plan.failed().entrySet()) {
            outbox.add(row(EventType.INVENTORY_FAILED, e.getKey(),
                    new InventoryFailedPayload(e.getValue(), 0, "INSUFFICIENT_STOCK")));
        }

        bulk.insertOutbox(outbox);

        // ---- 6. the guarded write --------------------------------------
        List<StockPlanner.PlannedLine> toApply = plan.lines().stream()
                .filter(l -> acceptedKeys.contains(l.orderId() + '\u0000' + l.sku()))
                .toList();

        List<StockPlanner.Delta> deltas = StockPlanner.toDeltas(toApply);
        int updated = bulk.applyReservationDeltas(deltas);

        if (updated != deltas.size()) {
            // Someone took the stock between our snapshot and this write. Roll
            // back everything -- reservations, outbox rows, the lot -- and let
            // the caller replan. Nothing above this line is observable to
            // anyone else until commit, so a rollback here is completely clean.
            meters.counter("inventory.replan").increment();
            throw new StalePlanException(
                    "Stale plan: applied " + updated + " of " + deltas.size() + " deltas");
        }

        // ---- 7. advance watermarks in the SAME transaction --------------
        bulk.advanceWatermarks(group, topic, maxOffsets(fresh));

        sample.stop(meters.timer("inventory.batch", "handler", "order"));
        meters.counter("inventory.reserve.ok").increment(reserved);
        meters.counter("inventory.reserve.fail").increment(plan.failed().size());

        log.debug("Order batch: {} fresh, {} skus, {} reserved, {} failed, {} replayed",
                fresh.size(), skus.size(), reserved, plan.failed().size(), replayed);
    }

    // ==================================================================
    // payment.failed - compensating transaction
    // ==================================================================

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void handlePaymentFailedBatch(String topic, String group,
                                         List<IncomingEvent> events) {

        List<IncomingEvent> fresh = dropReplayed(topic, group, events);
        if (fresh.isEmpty()) {
            return;
        }

        Map<String, String> reasonByOrder = new LinkedHashMap<>();
        for (IncomingEvent in : fresh) {
            PaymentFailedPayload payload = objectMapper.convertValue(
                    in.envelope().payload(), PaymentFailedPayload.class);
            reasonByOrder.put(in.envelope().aggregateId(),
                    payload.reason() == null ? "PAYMENT_FAILED" : payload.reason());
        }

        // Claim and read in one statement: whatever comes back is exclusively
        // ours to release, so a concurrent duplicate cannot release it too.
        List<AcceptedLine> claimed = bulk.claimReleases(reasonByOrder.keySet());

        if (!claimed.isEmpty()) {
            List<StockPlanner.Delta> deltas = StockPlanner.toDeltas(
                    claimed.stream()
                            .map(c -> new StockPlanner.PlannedLine(
                                    c.orderId(), c.sku(), c.bucketId(), c.quantity()))
                            .toList());

            int updated = bulk.applyReleaseDeltas(deltas);
            if (updated != deltas.size()) {
                // Releases add stock back, so the reserved_quantity >= q guard
                // failing means our bookkeeping has drifted. Unlike the reserve
                // path this is NOT benign contention -- fail loudly.
                throw new IllegalStateException(
                        "Release guard failed: " + updated + " of " + deltas.size()
                                + " bucket rows updated; reserved_quantity may have drifted");
            }

            Map<String, List<InventoryReleasedPayload.Line>> byOrder = new LinkedHashMap<>();
            for (AcceptedLine c : claimed) {
                byOrder.computeIfAbsent(c.orderId(), k -> new ArrayList<>())
                        .add(new InventoryReleasedPayload.Line(
                                c.sku(), c.quantity(), c.bucketId()));
            }

            List<OutboxRow> outbox = new ArrayList<>(byOrder.size());
            byOrder.forEach((orderId, lines) -> outbox.add(
                    row(EventType.INVENTORY_RELEASED, orderId,
                            new InventoryReleasedPayload(lines, reasonByOrder.get(orderId)))));
            bulk.insertOutbox(outbox);
        }

        bulk.advanceWatermarks(group, topic, maxOffsets(fresh));

        log.debug("Payment-failed batch: {} fresh, {} reservations released",
                fresh.size(), claimed.size());
    }

    // ==================================================================
    // helpers
    // ==================================================================

    /**
     * Drops every record at or below the durable watermark for its partition.
     *
     * <p>One SELECT of at most (partitions assigned to this thread) rows, versus
     * the old bulk INSERT ... ON CONFLICT of one row per message. Same guarantee,
     * a fraction of the write volume.
     */
    private List<IncomingEvent> dropReplayed(String topic, String group,
                                             List<IncomingEvent> events) {
        Map<Integer, Long> watermarks = bulk.readWatermarks(group, topic);
        if (watermarks.isEmpty()) {
            return events;
        }

        List<IncomingEvent> fresh = new ArrayList<>(events.size());
        for (IncomingEvent e : events) {
            Long mark = watermarks.get(e.partition());
            if (mark == null || e.offset() > mark) {
                fresh.add(e);
            }
        }

        int dropped = events.size() - fresh.size();
        if (dropped > 0) {
            meters.counter("inventory.duplicates", "level", "watermark").increment(dropped);
        }
        return fresh;
    }

    private static Map<Integer, Long> maxOffsets(List<IncomingEvent> events) {
        Map<Integer, Long> out = new HashMap<>();
        for (IncomingEvent e : events) {
            out.merge(e.partition(), e.offset(), Math::max);
        }
        return out;
    }

    private OutboxRow row(EventType type, String orderId, Object payload) {
        EventEnvelope envelope = EventEnvelope.of(
                type, orderId, objectMapper.valueToTree(payload));
        try {
            return new OutboxRow(
                    orderId,
                    type.wireName(),
                    props.kafka().topics().inventoryEvents(),
                    orderId,
                    objectMapper.writeValueAsString(envelope));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "Failed to serialize outbox payload for order " + orderId, e);
        }
    }
}