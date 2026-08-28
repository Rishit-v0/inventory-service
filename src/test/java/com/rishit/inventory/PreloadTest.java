package com.rishit.inventory;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
/**
 * Produces events and exits. Run this with the SERVICE STOPPED so the topic
 * builds a backlog, then start the service and measure the drain rate.
 *
 * mvn test -Dtest=PreloadTest -DfailIfNoTests=false -Dsku=LOAD-B16 -Dorders=200000
 */
public class PreloadTest {

    private static final String TOPIC = "order.events";
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    public void preload() throws Exception {
        String sku = System.getProperty("sku", "LOAD-B16");
        int orders = Integer.parseInt(System.getProperty("orders", "200000"));
        String runId = UUID.randomUUID().toString().substring(0, 8);

        System.out.printf("%n=== PRELOAD %s: %d events for %s ===%n", runId, orders, sku);

        Instant t0 = Instant.now();
        AtomicInteger acked = new AtomicInteger();

        try (Producer<String, String> producer = newProducer()) {
            for (int i = 0; i < orders; i++) {
                String orderId = "pre-" + runId + "-" + i;
                producer.send(new ProducerRecord<>(TOPIC, orderId, buildEvent(orderId, sku, 1)),
                        (md, ex) -> { if (ex == null) acked.incrementAndGet(); });
            }
            producer.flush();
        }

        Duration d = Duration.between(t0, Instant.now());
        System.out.printf("produced %d events in %d ms (%,.0f/s)%n",
                acked.get(), d.toMillis(), acked.get() / (d.toMillis() / 1000.0));
    }

    private Producer<String, String> newProducer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, 262144);
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 134217728L);
        return new KafkaProducer<>(p);
    }

    private String buildEvent(String orderId, String sku, int qty) throws Exception {
        Map<String, Object> item = Map.of("sku", sku, "quantity", qty);
        Map<String, Object> payload = Map.of(
                "customer_id", "preload-customer",
                "items", List.of(item));

        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("event_id", UUID.randomUUID().toString());
        envelope.put("event_type", "OrderCreated");
        envelope.put("aggregate_id", orderId);
        envelope.put("occurred_at", Instant.now().toString());
        envelope.put("payload", payload);
        return mapper.writeValueAsString(envelope);
    }
}