package com.rishit.inventory;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Drives load against a RUNNING inventory-service and measures end-to-end
 * throughput plus a hard oversele assertion.
 *
 * Run:  mvn test -Dtest=LoadTest -DfailIfNoTests=false
 */
public class LoadTest {

    // ---- knobs ----
    private static final String SKU = System.getProperty("sku", "LOAD-B01");
    private static final int ORDERS = Integer.getInteger("orders", 25_000);
    private static final int QTY_PER_ORDER = Integer.getInteger("qty", 1);
    private static final int SEEDED_UNITS = Integer.getInteger("seeded", 20_000);

    private static final String BOOTSTRAP = "localhost:9092";
    private static final String TOPIC = "order.events";
    private static final String JDBC =
            "jdbc:postgresql://localhost:5433/inventory_db";
    private static final String DB_USER = "app";
    private static final String DB_PASS = "app";

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    public void runLoad() throws Exception {

        String runId = UUID.randomUUID().toString().substring(0, 8);

        try (Connection db = DriverManager.getConnection(JDBC, DB_USER, DB_PASS)) {

            long baseline = countProcessed(db);
            long stockBefore = totalAvailable(db, SKU);

            System.out.printf("%n=== LOAD TEST %s ===%n", runId);
            System.out.printf("sku=%s buckets=%d orders=%d qty=%d stock=%d%n",
                    SKU, bucketCount(db, SKU), ORDERS, QTY_PER_ORDER, stockBefore);

            // ---------- produce ----------
            Instant produceStart = Instant.now();
            AtomicInteger acked = new AtomicInteger();

            try (Producer<String, String> producer = newProducer()) {
                for (int i = 0; i < ORDERS; i++) {
                    String orderId = "load-" + runId + "-" + i;
                    String json = buildEvent(orderId, SKU, QTY_PER_ORDER);
                    producer.send(new ProducerRecord<>(TOPIC, orderId, json),
                            (md, ex) -> {
                                if (ex == null) acked.incrementAndGet();
                            });
                }
                producer.flush();
            }

            Duration produceTime = Duration.between(produceStart, Instant.now());
            System.out.printf("produced %d events in %d ms (%,.0f/s)%n",
                    acked.get(), produceTime.toMillis(),
                    acked.get() / (produceTime.toMillis() / 1000.0));

            // ---------- wait for the service to drain ----------
            long target = baseline + ORDERS;
            Instant lastProgress = Instant.now();
            long lastCount = baseline;

            while (true) {
                long now = countProcessed(db);
                if (now >= target) break;

                if (now > lastCount) {
                    lastCount = now;
                    lastProgress = Instant.now();
                } else if (Duration.between(lastProgress, Instant.now())
                        .toSeconds() > 60) {
                    throw new IllegalStateException(
                            "Stalled at " + now + " of " + target);
                }
                Thread.sleep(100);
            }

            Duration total = Duration.between(produceStart, Instant.now());
            long outboxDrained = waitForOutboxEmpty(db);

            // ---------- results ----------
            long stockAfter = totalAvailable(db, SKU);
            long reserved = totalReserved(db, SKU);
            long reservationRows = countReservations(db, SKU);

            double throughput = ORDERS / (total.toMillis() / 1000.0);

            System.out.printf("%n--- RESULTS ---%n");
            System.out.printf("total wall time      : %d ms%n", total.toMillis());
            System.out.printf("end-to-end throughput: %,.0f orders/sec%n", throughput);
            System.out.printf("outbox drain         : %d ms after last event%n",
                    outboxDrained);
            System.out.printf("reservations created : %d%n", reservationRows);
            System.out.printf("units reserved       : %d%n", reserved);
            System.out.printf("available remaining  : %d%n", stockAfter);
            System.out.printf("conservation check   : %d + %d = %d (seeded %d)%n",
                    stockAfter, reserved, stockAfter + reserved, stockBefore);

            // ---------- assertions ----------
            if (stockAfter < 0) {
                throw new AssertionError("OVERSOLD: available=" + stockAfter);
            }
            if (stockAfter + reserved != stockBefore) {
                throw new AssertionError("UNITS LOST OR CREATED: "
                        + (stockAfter + reserved) + " != " + stockBefore);
            }
            if (reserved > SEEDED_UNITS) {
                throw new AssertionError("OVERSOLD: reserved " + reserved
                        + " > seeded " + SEEDED_UNITS);
            }
            System.out.println("PASS: no oversell, units conserved");
        }
    }

    // ------------------------------------------------------------------

    private Producer<String, String> newProducer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, 262_144);
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 134_217_728L);
        return new KafkaProducer<>(p);
    }

    private String buildEvent(String orderId, String sku, int qty)
            throws Exception {
        Map<String, Object> item = Map.of("sku", sku, "quantity", qty);
        Map<String, Object> payload = Map.of(
                "customer_id", "load-customer",
                "items", List.of(item));
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("event_id", UUID.randomUUID().toString());
        envelope.put("event_type", "OrderCreated");
        envelope.put("aggregate_id", orderId);
        envelope.put("occurred_at", Instant.now().toString());
        envelope.put("payload", payload);
        return mapper.writeValueAsString(envelope);
    }

    private long waitForOutboxEmpty(Connection db) throws Exception {
        Instant t0 = Instant.now();
        while (scalar(db, "SELECT count(*) FROM outbox_events") > 0) {
            if (Duration.between(t0, Instant.now()).toSeconds() > 120) {
                throw new IllegalStateException("Outbox never drained");
            }
            Thread.sleep(50);
        }
        return Duration.between(t0, Instant.now()).toMillis();
    }

    private long countProcessed(Connection db) throws Exception {
        return scalar(db,
                "SELECT COALESCE(SUM(last_offset + 1), 0) FROM consumer_offsets "
                        + "WHERE topic = 'order.events'");
    }

    private long totalAvailable(Connection db, String sku) throws Exception {
        return scalar(db, "SELECT COALESCE(SUM(available_quantity),0) "
                + "FROM inventory_stock WHERE sku = '" + sku + "'");
    }

    private long totalReserved(Connection db, String sku) throws Exception {
        return scalar(db, "SELECT COALESCE(SUM(reserved_quantity),0) "
                + "FROM inventory_stock WHERE sku = '" + sku + "'");
    }

    private long countReservations(Connection db, String sku) throws Exception {
        return scalar(db, "SELECT count(*) FROM stock_reservations "
                + "WHERE sku = '" + sku + "'");
    }

    private long bucketCount(Connection db, String sku) throws Exception {
        return scalar(db, "SELECT count(*) FROM inventory_stock "
                + "WHERE sku = '" + sku + "'");
    }

    private long scalar(Connection db, String sql) throws Exception {
        try (Statement s = db.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}