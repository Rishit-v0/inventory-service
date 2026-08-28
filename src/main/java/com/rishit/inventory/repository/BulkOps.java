package com.rishit.inventory.repository;

import com.rishit.inventory.service.StockPlanner;
import com.rishit.inventory.service.StockPlanner.Delta;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Every statement in here is a SINGLE round trip that operates on a whole batch,
 * using Postgres array parameters plus unnest() to turn N logical rows into one
 * network call.
 *
 * <p>This is the core throughput idea of the rewrite. The previous version made
 * a number of round trips proportional to the number of ORDERS. This version
 * makes a number proportional to the number of BATCHES. At 500 records per
 * batch that is a ~500x reduction in database round trips, and round-trip
 * latency was the dominant cost.
 */
@Repository
public class BulkOps {

    private final JdbcTemplate jdbc;

    public BulkOps(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // ==================================================================
    // 1. Offset watermarks (replaces processed_messages)
    // ==================================================================

    private static final String SELECT_WATERMARKS = """
            SELECT partition_id, last_offset
            FROM consumer_offsets
            WHERE consumer_group = ? AND topic = ?
            """;

    /**
     * Returns partition -> highest offset already durably processed.
     * Partitions with no row yet are simply absent from the map.
     */
    public Map<Integer, Long> readWatermarks(String group, String topic) {
        Map<Integer, Long> out = new HashMap<>();
        jdbc.query(SELECT_WATERMARKS,
                ps -> {
                    ps.setString(1, group);
                    ps.setString(2, topic);
                },
                rs -> {
                    out.put(rs.getInt("partition_id"), rs.getLong("last_offset"));
                });
        return out;
    }

    private static final String UPSERT_WATERMARKS = """
            INSERT INTO consumer_offsets (consumer_group, topic, partition_id, last_offset)
            SELECT ?, ?, p, o
            FROM unnest(CAST(? AS int[]), CAST(? AS bigint[])) AS t(p, o)
            ON CONFLICT (consumer_group, topic, partition_id)
            DO UPDATE SET last_offset = GREATEST(consumer_offsets.last_offset,
                                                 EXCLUDED.last_offset),
                          updated_at  = now()
            """;

    /**
     * GREATEST() on conflict makes this safe against out-of-order application:
     * a watermark can only ever move forward, so a delayed retry of an older
     * batch cannot rewind it and cause reprocessing.
     */
    public void advanceWatermarks(String group, String topic, Map<Integer, Long> maxOffsets) {
        if (maxOffsets.isEmpty()) {
            return;
        }
        Integer[] parts = maxOffsets.keySet().toArray(Integer[]::new);
        Long[] offs = new Long[parts.length];
        for (int i = 0; i < parts.length; i++) {
            offs[i] = maxOffsets.get(parts[i]);
        }

        jdbc.update(UPSERT_WATERMARKS, ps -> {
            ps.setString(1, group);
            ps.setString(2, topic);
            ps.setArray(3, array(ps, "int4", parts));
            ps.setArray(4, array(ps, "int8", offs));
        });
    }

    // ==================================================================
    // 2. Stock availability snapshot (no locks taken)
    // ==================================================================

    private static final String READ_STOCK = """
            SELECT sku, bucket_id, available_quantity
            FROM inventory_stock
            WHERE sku = ANY(CAST(? AS varchar[]))
            """;

    /**
     * A deliberately UNLOCKED read used only for planning. It can be stale.
     * That is fine and intentional: the authoritative check is the guarded
     * UPDATE in {@link #applyReservationDeltas}, which refuses to drive any
     * bucket negative. A stale plan costs us a replan, never a correctness bug.
     */
    public Map<String, Map<Short, Integer>> readAvailability(Collection<String> skus) {
        Map<String, Map<Short, Integer>> out = new HashMap<>();
        String[] arr = skus.toArray(String[]::new);

        jdbc.query(READ_STOCK,
                ps -> ps.setArray(1, array(ps, "varchar", arr)),
                rs -> {
                    out.computeIfAbsent(rs.getString("sku"), k -> new HashMap<>())
                            .put(rs.getShort("bucket_id"), rs.getInt("available_quantity"));
                });
        return out;
    }

    // ==================================================================
    // 3. Reservations - insert is ALSO the deduplication mechanism
    // ==================================================================

    private static final String INSERT_RESERVATIONS = """
            INSERT INTO stock_reservations
                (id, order_id, sku, bucket_id, quantity, status, created_at)
            SELECT nextval('stock_reservations_seq'), o, s, b, q, 'RESERVED', now()
            FROM unnest(CAST(? AS varchar[]),
                        CAST(? AS varchar[]),
                        CAST(? AS int[]),
                        CAST(? AS int[])) AS t(o, s, b, q)
            ON CONFLICT (order_id, sku) DO NOTHING
            RETURNING order_id, sku, bucket_id, quantity
            """;

    public record AcceptedLine(String orderId, String sku, short bucketId, int quantity) {
    }

    /**
     * Inserts the planned reservation rows and returns ONLY the ones the
     * database accepted as new.
     *
     * <p>This is the load-bearing idea for correctness. The uniqueness
     * constraint on (order_id, sku) means a replayed order can never create a
     * second reservation, and because this INSERT runs BEFORE any stock is
     * decremented, a replay also never decrements stock twice. Deduplication is
     * on the BUSINESS key, not on a message id -- which is strictly stronger:
     * it survives a producer re-publishing the same order under a fresh
     * event_id, which the old processed_messages approach did not.
     */
    public List<AcceptedLine> insertReservations(List<StockPlanner.PlannedLine> lines) {
        if (lines.isEmpty()) {
            return List.of();
        }

        int n = lines.size();
        String[] orders = new String[n];
        String[] skus = new String[n];
        Integer[] buckets = new Integer[n];
        Integer[] qtys = new Integer[n];

        for (int i = 0; i < n; i++) {
            StockPlanner.PlannedLine l = lines.get(i);
            orders[i] = l.orderId();
            skus[i] = l.sku();
            buckets[i] = (int) l.bucketId();
            qtys[i] = l.quantity();
        }

        List<AcceptedLine> accepted = new ArrayList<>(n);
        jdbc.query(INSERT_RESERVATIONS,
                ps -> {
                    ps.setArray(1, array(ps, "varchar", orders));
                    ps.setArray(2, array(ps, "varchar", skus));
                    ps.setArray(3, array(ps, "int4", buckets));
                    ps.setArray(4, array(ps, "int4", qtys));
                },
                rs -> {
                    accepted.add(new AcceptedLine(
                            rs.getString("order_id"),
                            rs.getString("sku"),
                            rs.getShort("bucket_id"),
                            rs.getInt("quantity")));
                });
        return accepted;
    }

    // ==================================================================
    // 4. The guarded stock update - the only statement that takes hot locks
    // ==================================================================

    private static final String APPLY_RESERVE = """
            UPDATE inventory_stock s
            SET available_quantity = s.available_quantity - d.q,
                reserved_quantity  = s.reserved_quantity  + d.q
            FROM unnest(CAST(? AS varchar[]),
                        CAST(? AS int[]),
                        CAST(? AS int[])) AS d(sku, bucket, q)
            WHERE s.sku = d.sku
              AND s.bucket_id = d.bucket
              AND s.available_quantity >= d.q
            """;

    /**
     * Applies every (sku, bucket) delta for the whole batch in one statement,
     * and returns how many bucket rows it actually updated.
     *
     * <p>The {@code available_quantity >= d.q} predicate is the oversell guard.
     * If the caller's plan was built on a stale snapshot and someone else took
     * the stock in the meantime, the row simply does not match, the count comes
     * back short, and the caller rolls back and replans. Overselling is not
     * prevented by application logic here -- it is prevented by a predicate the
     * database evaluates while holding the row lock.
     *
     * @return number of bucket rows updated; caller must compare against the
     * number of deltas submitted
     */
    public int applyReservationDeltas(List<Delta> deltas) {
        return applyDeltas(APPLY_RESERVE, deltas);
    }

    private static final String APPLY_RELEASE = """
            UPDATE inventory_stock s
            SET available_quantity = s.available_quantity + d.q,
                reserved_quantity  = s.reserved_quantity  - d.q
            FROM unnest(CAST(? AS varchar[]),
                        CAST(? AS int[]),
                        CAST(? AS int[])) AS d(sku, bucket, q)
            WHERE s.sku = d.sku
              AND s.bucket_id = d.bucket
              AND s.reserved_quantity >= d.q
            """;

    public int applyReleaseDeltas(List<Delta> deltas) {
        return applyDeltas(APPLY_RELEASE, deltas);
    }

    private int applyDeltas(String sql, List<Delta> deltas) {
        if (deltas.isEmpty()) {
            return 0;
        }
        int n = deltas.size();
        String[] skus = new String[n];
        Integer[] buckets = new Integer[n];
        Integer[] qtys = new Integer[n];

        for (int i = 0; i < n; i++) {
            Delta d = deltas.get(i);
            skus[i] = d.sku();
            buckets[i] = (int) d.bucketId();
            qtys[i] = d.quantity();
        }

        return jdbc.update(sql, ps -> {
            ps.setArray(1, array(ps, "varchar", skus));
            ps.setArray(2, array(ps, "int4", buckets));
            ps.setArray(3, array(ps, "int4", qtys));
        });
    }

    // ==================================================================
    // 5. Compensating path - claim and read in one statement
    // ==================================================================

    private static final String CLAIM_RELEASES = """
            UPDATE stock_reservations
            SET status = 'RELEASED', released_at = now()
            WHERE order_id = ANY(CAST(? AS varchar[]))
              AND status = 'RESERVED'
            RETURNING order_id, sku, bucket_id, quantity
            """;

    /**
     * Flips reservations to RELEASED and returns what it flipped, atomically.
     *
     * <p>The old code did a SELECT, then released each row in a loop. That is a
     * read-then-write race: two concurrent payment.failed events for the same
     * order could both read RESERVED and both release, returning the stock
     * twice. Folding the claim and the read into one UPDATE ... RETURNING makes
     * double-release structurally impossible -- the second caller's UPDATE
     * matches zero rows because the status is already RELEASED.
     */
    public List<AcceptedLine> claimReleases(Collection<String> orderIds) {
        if (orderIds.isEmpty()) {
            return List.of();
        }
        String[] arr = orderIds.toArray(String[]::new);
        List<AcceptedLine> out = new ArrayList<>();

        jdbc.query(CLAIM_RELEASES,
                ps -> ps.setArray(1, array(ps, "varchar", arr)),
                rs -> {
                    out.add(new AcceptedLine(
                            rs.getString("order_id"),
                            rs.getString("sku"),
                            rs.getShort("bucket_id"),
                            rs.getInt("quantity")));
                });
        return out;
    }

    // ==================================================================
    // 6. Outbox
    // ==================================================================

    private static final String INSERT_OUTBOX = """
            INSERT INTO outbox_events
                (id, aggregate_id, event_type, topic, partition_key, payload)
            SELECT nextval('outbox_events_seq'), a, e, t, k, CAST(p AS jsonb)
            FROM unnest(CAST(? AS varchar[]),
                        CAST(? AS varchar[]),
                        CAST(? AS varchar[]),
                        CAST(? AS varchar[]),
                        CAST(? AS text[])) AS x(a, e, t, k, p)
            """;

    public record OutboxRow(String aggregateId, String eventType, String topic,
                            String partitionKey, String payload) {
    }

    public int insertOutbox(List<OutboxRow> rows) {
        if (rows.isEmpty()) {
            return 0;
        }
        int n = rows.size();
        String[] agg = new String[n];
        String[] types = new String[n];
        String[] topics = new String[n];
        String[] keys = new String[n];
        String[] payloads = new String[n];

        for (int i = 0; i < n; i++) {
            OutboxRow r = rows.get(i);
            agg[i] = r.aggregateId();
            types[i] = r.eventType();
            topics[i] = r.topic();
            keys[i] = r.partitionKey();
            payloads[i] = r.payload();
        }

        return jdbc.update(INSERT_OUTBOX, ps -> {
            ps.setArray(1, array(ps, "varchar", agg));
            ps.setArray(2, array(ps, "varchar", types));
            ps.setArray(3, array(ps, "varchar", topics));
            ps.setArray(4, array(ps, "varchar", keys));
            ps.setArray(5, array(ps, "text", payloads));
        });
    }

    // ==================================================================

    private static Array array(PreparedStatement ps, String type, Object[] values)
            throws SQLException {
        Connection c = ps.getConnection();
        return c.createArrayOf(type, values);
    }
}