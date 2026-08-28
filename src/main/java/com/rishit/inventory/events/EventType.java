package com.rishit.inventory.events;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

public enum EventType {

    ORDER_CREATED("OrderCreated"),
    PAYMENT_SUCCEEDED("PaymentSucceeded"),
    PAYMENT_FAILED("PaymentFailed"),
    PAYMENT_REFUNDED("PaymentRefunded"),
    INVENTORY_RESERVED("InventoryReserved"),
    INVENTORY_FAILED("InventoryFailed"),
    INVENTORY_RELEASED("InventoryReleased");

    private final String wireName;

    EventType(String wireName) {
        this.wireName = wireName;
    }

    @JsonValue
    public String wireName() {
        return wireName;
    }

    @JsonCreator
    public static EventType fromWire(String value) {
        for (EventType t : values()) {
            if (t.wireName.equals(value)) {
                return t;
            }
        }
        throw new IllegalArgumentException("Unknown event_type: " + value);
    }
}