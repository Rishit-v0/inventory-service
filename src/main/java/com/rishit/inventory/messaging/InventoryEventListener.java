package com.rishit.inventory.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rishit.inventory.config.AppProperties;
import com.rishit.inventory.events.EventEnvelope;
import com.rishit.inventory.events.EventType;
import com.rishit.inventory.exception.StalePlanException;
import com.rishit.inventory.service.ReservationService;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;

/**
 * Kafka entry point.
 *
 * <p>Two responsibilities the old listener did not have:
 *
 * <ol>
 *   <li><b>Bucket affinity.</b> Derives a preferred stock bucket from the Kafka
 *       partitions in the batch, so different consumer threads naturally aim at
 *       different rows.</li>
 *   <li><b>Replan retries.</b> {@link StalePlanException} means the batch lost a
 *       race and its transaction rolled back cleanly. Retrying is correct and
 *       cheap. It must happen HERE, outside the transaction -- retrying inside
 *       would reuse the rolled-back transaction and fail immediately.</li>
 * </ol>
 */
@Component
public class InventoryEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventListener.class);

    private final ReservationService reservationService;
    private final ObjectMapper objectMapper;
    private final AppProperties props;
    private final MeterRegistry meters;

    public InventoryEventListener(ReservationService reservationService,
                                  ObjectMapper objectMapper,
                                  AppProperties props,
                                  MeterRegistry meters) {
        this.reservationService = reservationService;
        this.objectMapper = objectMapper;
        this.props = props;
        this.meters = meters;
    }

    @KafkaListener(topics = "${app.kafka.topics.order-events}", groupId = "inventory-service")
    public void onOrderEvents(List<ConsumerRecord<String, String>> records,
                              Acknowledgment ack) {

        List<IncomingEvent> batch = parse(records, EventType.ORDER_CREATED);

        if (!batch.isEmpty()) {
            int affinity = affinityOf(batch);
            withReplanRetries(attempt -> reservationService.handleOrderBatch(
                    records.get(0).topic(),
                    props.kafka().consumerGroup(),
                    batch,
                    // Shift the preferred bucket on each retry. If we lost a race
                    // for bucket N, aiming at N again is the least promising move.
                    affinity + attempt));
        }
        ack.acknowledge();
    }

    @KafkaListener(topics = "${app.kafka.topics.payment-events}", groupId = "inventory-service")
    public void onPaymentEvents(List<ConsumerRecord<String, String>> records,
                                Acknowledgment ack) {

        List<IncomingEvent> batch = parse(records, EventType.PAYMENT_FAILED);

        if (!batch.isEmpty()) {
            reservationService.handlePaymentFailedBatch(
                    records.get(0).topic(),
                    props.kafka().consumerGroup(),
                    batch);
        }
        ack.acknowledge();
    }

    // ------------------------------------------------------------------

    /**
     * Retries a batch whose plan went stale, with jittered exponential backoff.
     *
     * <p>The jitter matters more than it looks. Without it, two threads that
     * collide will back off for exactly the same interval and collide again on
     * the retry -- a lockstep livelock. Randomising the wait breaks the
     * synchronisation.
     */
    private void withReplanRetries(Consumer<Integer> work) {
        ExponentialBackOff backOff = new ExponentialBackOff(5L, 2.0);
        backOff.setMaxInterval(200L);
        backOff.setMaxElapsedTime(10_000L);
        BackOffExecution execution = backOff.start();

        int attempt = 0;
        while (true) {
            try {
                work.accept(attempt);
                if (attempt > 0) {
                    meters.counter("inventory.replan.recovered").increment();
                }
                return;
            } catch (StalePlanException e) {
                long wait = execution.nextBackOff();
                if (wait == BackOffExecution.STOP) {
                    // Give up and let the container error handler take over:
                    // retry from the broker, then dead-letter. Losing this many
                    // races in a row means something is genuinely wrong, not
                    // just busy.
                    throw e;
                }
                attempt++;
                sleep(wait + ThreadLocalRandom.current().nextLong(wait + 1));
            }
        }
    }

    /**
     * Picks a starting bucket from the batch's lowest partition number.
     *
     * <p>Partition assignment is stable between rebalances, so a given consumer
     * thread keeps returning the same affinity and keeps hitting the same
     * bucket. That is the point: the bucket row stays hot in that backend's
     * cache and, more importantly, no other thread is competing for it.
     */
    private int affinityOf(List<IncomingEvent> batch) {
        int min = Integer.MAX_VALUE;
        for (IncomingEvent e : batch) {
            min = Math.min(min, e.partition());
        }
        return min;
    }

    private List<IncomingEvent> parse(List<ConsumerRecord<String, String>> records,
                                      EventType wanted) {
        List<IncomingEvent> out = new ArrayList<>(records.size());

        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, String> record = records.get(i);
            EventEnvelope envelope;
            try {
                envelope = objectMapper.readValue(record.value(), EventEnvelope.class);
            } catch (Exception e) {
                throw new BatchListenerFailedException(
                        "Malformed record at offset " + record.offset(), e, i);
            }
            if (envelope.eventType() == wanted) {
                out.add(new IncomingEvent(envelope, record.partition(), record.offset()));
            }
        }
        return out;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while backing off", e);
        }
    }
}