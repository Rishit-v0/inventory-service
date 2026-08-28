package com.rishit.inventory.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.rishit.inventory.exception.DuplicateMessageException;
import com.rishit.inventory.exception.UnknownSkuException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
public class KafkaConfig {

    private final AppProperties props;

    public KafkaConfig(AppProperties props) {
        this.props = props;
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, String> template) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (record, exception) -> new TopicPartition(
                        record.topic() + props.kafka().dlqSuffix(), -1)
        );

        ExponentialBackOff backOff = new ExponentialBackOff(200L, 2.0);
        backOff.setMaxInterval(5_000L);
        backOff.setMaxElapsedTime(15_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);

        handler.addNotRetryableExceptions(
                DuplicateMessageException.class,
                UnknownSkuException.class,
                DeserializationException.class,
                JsonProcessingException.class,
                IllegalArgumentException.class
        );

        handler.setCommitRecovered(true);
        handler.setLogLevel(org.springframework.kafka.KafkaException.Level.WARN);

        return handler;
    }
}