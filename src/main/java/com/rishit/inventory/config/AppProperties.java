package com.rishit.inventory.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app")
public record AppProperties(KafkaProps kafka,
                            OutboxProps outbox,
                            ReservationProps reservation) {

    /**
     * @param consumerGroup part of the primary key of consumer_offsets. It must
     *                      match the groupId on the listeners, or the service
     *                      will read watermarks belonging to nobody and
     *                      reprocess everything after a restart.
     */
    public record KafkaProps(Topics topics, String dlqSuffix, String consumerGroup) {

        public record Topics(String orderEvents,
                             String paymentEvents,
                             String inventoryEvents) {
        }
    }

    /**
     * @param inFlightBatches how many claimed batches may be awaiting broker
     *                        acknowledgement at once. Above 1, the drainer stops
     *                        blocking on every send and starts pipelining.
     */
    public record OutboxProps(long pollIntervalMs,
                              int batchSize,
                              int publisherThreads,
                              long backlogPauseThreshold,
                              int inFlightBatches) {
    }

    public record ReservationProps(int bucketProbeRetries,
                                   short defaultBucketCount) {
    }
}