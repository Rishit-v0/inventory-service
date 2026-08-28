package com.rishit.inventory.service;

import com.rishit.inventory.events.OrderCreatedPayload;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Decides, entirely in memory, which bucket each order line should draw from.
 *
 * <h2>Why bucket affinity</h2>
 * The original design let the database pick the bucket via
 * {@code ORDER BY bucket_id LIMIT 1 FOR UPDATE SKIP LOCKED}. Because every
 * thread ordered by bucket_id, every thread wanted bucket 0 first, and sharding
 * only helped once SKIP LOCKED had already bounced threads off each other.
 *
 * <p>Here the caller supplies an affinity derived from the Kafka partition it
 * owns. Thread A starts its search at bucket (affinity % n), thread B starts
 * somewhere else. Two threads only collide when one has drained its preferred
 * bucket and has to spill. Contention stops being the common case and becomes
 * the exhaustion case.
 */
public final class StockPlanner {

    /** One reservation row we intend to write. */
    public record PlannedLine(String orderId, String sku, short bucketId, int quantity) {
    }

    /** One aggregated (sku, bucket) stock movement for the whole batch. */
    public record Delta(String sku, short bucketId, int quantity) {
    }

    /**
     * @param lines     every reservation row to insert, across all orders
     * @param failed    orderId -> the first sku that could not be satisfied
     * @param satisfied orderId -> its lines, for orders that were fully allocated
     */
    public record Plan(List<PlannedLine> lines,
                       Map<String, String> failed,
                       Map<String, List<PlannedLine>> satisfied) {
    }

    private StockPlanner() {
    }

    /**
     * @param orders       orderId -> requested items, in arrival order
     * @param availability sku -> (bucket -> available units), a possibly stale snapshot
     * @param affinity     preferred starting bucket index for this consumer thread
     */
    public static Plan plan(Map<String, List<OrderCreatedPayload.Item>> orders,
                            Map<String, Map<Short, Integer>> availability,
                            int affinity) {

        // Work on a mutable copy so we can decrement as we go and never plan
        // the same unit twice within a batch. TreeMap gives a stable bucket
        // ordering, which keeps the rotation below deterministic.
        Map<String, TreeMap<Short, Integer>> remaining = new HashMap<>();
        availability.forEach((sku, buckets) -> remaining.put(sku, new TreeMap<>(buckets)));

        List<PlannedLine> all = new ArrayList<>();
        Map<String, String> failed = new LinkedHashMap<>();
        Map<String, List<PlannedLine>> satisfied = new LinkedHashMap<>();

        for (Map.Entry<String, List<OrderCreatedPayload.Item>> order : orders.entrySet()) {
            String orderId = order.getKey();

            // Tentative: an order is all-or-nothing. If line 3 of 4 cannot be
            // filled we must hand back the units we tentatively took for lines
            // 1 and 2, or a later order in this same batch would be told there
            // is no stock when there is.
            List<PlannedLine> tentative = new ArrayList<>(order.getValue().size());
            String failedSku = null;

            for (OrderCreatedPayload.Item item : order.getValue()) {
                Short bucket = pickBucket(remaining.get(item.sku()), item.quantity(), affinity);
                if (bucket == null) {
                    failedSku = item.sku();
                    break;
                }
                remaining.get(item.sku()).merge(bucket, -item.quantity(), Integer::sum);
                tentative.add(new PlannedLine(orderId, item.sku(), bucket, item.quantity()));
            }

            if (failedSku != null) {
                for (PlannedLine l : tentative) {
                    remaining.get(l.sku()).merge(l.bucketId(), l.quantity(), Integer::sum);
                }
                failed.put(orderId, failedSku);
            } else {
                all.addAll(tentative);
                satisfied.put(orderId, tentative);
            }
        }

        return new Plan(all, failed, satisfied);
    }

    /**
     * Finds a bucket holding at least {@code qty}, starting at the affinity
     * offset and wrapping around.
     *
     * <p>A reservation row carries exactly one bucket_id, so a single order line
     * must be satisfied from a single bucket -- we never split one line across
     * two buckets. This is a real limitation: with 16 buckets of 100 units each,
     * an order for 150 units fails even though 1600 units exist. Bucket count
     * should therefore be chosen so that a typical order fits comfortably inside
     * one bucket. For consumer retail (order sizes of 1-5) that is trivially
     * true. For wholesale it would not be, and the schema would need a
     * reservation-to-bucket join table instead.
     */
    private static Short pickBucket(TreeMap<Short, Integer> buckets, int qty, int affinity) {
        if (buckets == null || buckets.isEmpty()) {
            return null;
        }
        List<Short> ids = new ArrayList<>(buckets.keySet());
        int n = ids.size();
        int start = Math.floorMod(affinity, n);

        for (int i = 0; i < n; i++) {
            Short id = ids.get((start + i) % n);
            if (buckets.get(id) >= qty) {
                return id;
            }
        }
        return null;
    }

    /**
     * Collapses per-line movements into one delta per (sku, bucket), so the
     * batch touches each stock row exactly once no matter how many orders it
     * contains. 500 orders against one SKU become one row update, not 500.
     */
    public static List<Delta> toDeltas(List<PlannedLine> lines) {
        Map<String, Integer> merged = new LinkedHashMap<>();
        Map<String, Delta> keys = new LinkedHashMap<>();

        for (PlannedLine l : lines) {
            String key = l.sku() + '\u0000' + l.bucketId();
            merged.merge(key, l.quantity(), Integer::sum);
            keys.putIfAbsent(key, new Delta(l.sku(), l.bucketId(), 0));
        }

        List<Delta> out = new ArrayList<>(merged.size());
        merged.forEach((key, qty) -> {
            Delta d = keys.get(key);
            out.add(new Delta(d.sku(), d.bucketId(), qty));
        });
        return out;
    }
}