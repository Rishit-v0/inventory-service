package com.rishit.inventory.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;

import java.time.OffsetDateTime;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record EventEnvelope(
        String eventId,
        EventType eventType,
        String aggregateId,
        OffsetDateTime occurredAt,
        JsonNode payload
) {

    public static EventEnvelope of(EventType type, String aggregateId, JsonNode payload) {
        return new EventEnvelope(
                UUID.randomUUID().toString(),
                type,
                aggregateId,
                OffsetDateTime.now(),
                payload);
    }
}