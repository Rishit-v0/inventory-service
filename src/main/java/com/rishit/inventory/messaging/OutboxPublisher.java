package com.rishit.inventory.messaging;

import com.rishit.inventory.config.AppProperties;
import com.rishit.inventory.repository.OutboxEventRepository;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxDrainer drainer;
    private final OutboxEventRepository outboxRepository;
    private final KafkaListenerEndpointRegistry registry;
    private final AppProperties props;
    private final MeterRegistry meters;

    private ScheduledExecutorService pool;

    public OutboxPublisher(OutboxDrainer drainer,
                           OutboxEventRepository outboxRepository,
                           KafkaListenerEndpointRegistry registry,
                           AppProperties props,
                           MeterRegistry meters) {
        this.drainer = drainer;
        this.outboxRepository = outboxRepository;
        this.registry = registry;
        this.props = props;
        this.meters = meters;
    }

    @PostConstruct
    public void start() {
        int threads = props.outbox().publisherThreads();
        long interval = props.outbox().pollIntervalMs();

        pool = Executors.newScheduledThreadPool(threads, r -> {
            Thread t = new Thread(r);
            t.setName("outbox-publisher");
            t.setDaemon(true);
            return t;
        });

        for (int i = 0; i < threads; i++) {
            pool.scheduleWithFixedDelay(this::drainSafely,
                    interval, interval, TimeUnit.MILLISECONDS);
        }

        // Approximate, statistics-based, and cheap. The old gauge ran
        // SELECT count(*) on every Prometheus scrape, so adding a dashboard
        // literally slowed the service down.
        meters.gauge("outbox.backlog.approx", outboxRepository,
                repo -> (double) repo.approximateBacklog());

        log.info("Outbox publisher started: {} threads, {}ms interval", threads, interval);
    }

    private void drainSafely() {
        try {
            int n = drainer.drainOnce();
            while (n >= props.outbox().batchSize()) {
                n = drainer.drainOnce();
            }
        } catch (Exception e) {
            log.error("Outbox drain failed", e);
        }
    }

    /**
     * Backpressure: if the outbox grows faster than it drains, pause
     * consumption rather than accepting work we cannot publish.
     *
     * <p>Now an index probe bounded at threshold+1 rows rather than a full count.
     */
    @Scheduled(fixedDelay = 2000)
    public void checkBacklog() {
        boolean overloaded =
                outboxRepository.backlogExceeds(props.outbox().backlogPauseThreshold());

        for (MessageListenerContainer container : registry.getListenerContainers()) {
            if (overloaded && !container.isContainerPaused()) {
                log.warn("Outbox backlog over threshold, pausing consumers");
                container.pause();
            } else if (!overloaded && container.isContainerPaused()) {
                log.info("Outbox backlog recovered, resuming consumers");
                container.resume();
            }
        }
    }

    @PreDestroy
    public void stop() {
        if (pool != null) {
            pool.shutdown();
        }
    }
}