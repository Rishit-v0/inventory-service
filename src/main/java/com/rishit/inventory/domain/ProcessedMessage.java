package com.rishit.inventory.domain;

import jakarta.persistence.*;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

@Entity
@Table(name = "processed_messages")
@IdClass(ProcessedMessage.Key.class)
public class ProcessedMessage {

    @Id
    @Column(name = "message_id", length = 64)
    private String messageId;

    @Id
    @Column(name = "handler", length = 64)
    private String handler;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedMessage() {
    }

    public String getMessageId() { return messageId; }
    public String getHandler() { return handler; }
    public Instant getProcessedAt() { return processedAt; }

    public static class Key implements Serializable {
        private String messageId;
        private String handler;

        public Key() {
        }

        public Key(String messageId, String handler) {
            this.messageId = messageId;
            this.handler = handler;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Key that)) return false;
            return Objects.equals(messageId, that.messageId)
                    && Objects.equals(handler, that.handler);
        }

        @Override
        public int hashCode() {
            return Objects.hash(messageId, handler);
        }
    }
}