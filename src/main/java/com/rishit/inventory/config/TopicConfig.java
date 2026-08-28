package com.rishit.inventory.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class TopicConfig {

    private static final int PARTITIONS = 24;
    private static final int DLQ_PARTITIONS = 6;
    private static final short REPLICAS = 1;
    private static final String DLQ_RETENTION_MS = "1209600000"; // 14 days

    private final AppProperties props;

    public TopicConfig(AppProperties props) {
        this.props = props;
    }

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(props.kafka().topics().orderEvents())
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .config("compression.type", "producer")
                .build();
    }

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(props.kafka().topics().paymentEvents())
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .config("compression.type", "producer")
                .build();
    }

    @Bean
    public NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(props.kafka().topics().inventoryEvents())
                .partitions(PARTITIONS)
                .replicas(REPLICAS)
                .config("compression.type", "producer")
                .build();
    }

    @Bean
    public NewTopic orderEventsDlqTopic() {
        return TopicBuilder.name(props.kafka().topics().orderEvents()
                        + props.kafka().dlqSuffix())
                .partitions(DLQ_PARTITIONS)
                .replicas(REPLICAS)
                .config("retention.ms", DLQ_RETENTION_MS)
                .build();
    }

    @Bean
    public NewTopic paymentEventsDlqTopic() {
        return TopicBuilder.name(props.kafka().topics().paymentEvents()
                        + props.kafka().dlqSuffix())
                .partitions(DLQ_PARTITIONS)
                .replicas(REPLICAS)
                .config("retention.ms", DLQ_RETENTION_MS)
                .build();
    }
}