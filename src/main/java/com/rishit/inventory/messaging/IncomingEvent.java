package com.rishit.inventory.messaging;

import com.rishit.inventory.events.EventEnvelope;

/**
 * A parsed event plus the Kafka coordinates it arrived on.
 */
public record IncomingEvent(EventEnvelope envelope, int partition, long offset) {
}