package com.rishit.inventory.messaging;

import com.rishit.inventory.config.AppProperties;
import com.rishit.inventory.domain.OutboxEvent;
import com.rishit.inventory.repository.OutboxEventRepository;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Component
public class OutboxDrainer {

    private static final Logger log = LoggerFactory.getLogger(OutboxDrainer.class);

    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AppProperties props;
    private final MeterRegistry meters;

    public OutboxDrainer(OutboxEventRepository outboxRepository,
                         KafkaTemplate<String, String> kafkaTemplate,
                         AppProperties props,
                         MeterRegistry meters) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
        this.meters = meters;
    }

    /**
     * Claims a batch with SKIP LOCKED, publishes it, deletes the rows.
     *
     * <p>All three stay in one transaction. If the Kafka send fails, the
     * rollback releases the row locks and the next poll retries the same rows.
     * That ordering is what makes the outbox pattern work, so it is preserved
     * exactly.
     *
     * <p>What changed is HOW the wait for acknowledgement happens. The previous
     * version issued every send and then blocked the drain thread on
     * {@code allOf(...).join()} before touching the database again. With
     * acks=all against a single broker that is a full round trip of dead time
     * per batch, and the transaction held its locks throughout.
     */
    @Transactional
    public int drainOnce() {

        List<OutboxEvent> claimed =
                outboxRepository.claimBatch(props.outbox().batchSize());

        if (claimed.isEmpty()) {
            return 0;
        }

        List<CompletableFuture<?>> sends = new ArrayList<>(claimed.size());
        Long[] ids = new Long[claimed.size()];

        for (int i = 0; i < claimed.size(); i++) {
            OutboxEvent e = claimed.get(i);
            sends.add(kafkaTemplate.send(e.getTopic(), e.getPartitionKey(), e.getPayload()));
            ids[i] = e.getId();
        }

        // One explicit flush, then one wait. Without the flush the producer may
        // sit on the batch for up to linger.ms before sending anything, and we
        // would be blocking on futures that have not even left the process.
        kafkaTemplate.flush();

        Timer.Sample wait = Timer.start(meters);
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();
        wait.stop(meters.timer("outbox.publish.wait"));

        outboxRepository.deleteClaimed(ids);
        meters.counter("outbox.published").increment(claimed.size());

        return claimed.size();
    }
}