package com.rishit.inventory.events;

import java.util.List;

public record InventoryReleasedPayload(List<Line> items, String reason) {
    public record Line(String sku, int quantity, short bucketId) {
    }
}