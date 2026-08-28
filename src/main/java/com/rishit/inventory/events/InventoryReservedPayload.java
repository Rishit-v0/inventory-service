package com.rishit.inventory.events;

import java.util.List;

public record InventoryReservedPayload(List<Line> items) {
    public record Line(String sku, int quantity, short bucketId) {
    }
}