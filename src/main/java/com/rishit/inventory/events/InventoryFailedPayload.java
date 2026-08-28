package com.rishit.inventory.events;

public record InventoryFailedPayload(String sku, int requested, String reason) {
}