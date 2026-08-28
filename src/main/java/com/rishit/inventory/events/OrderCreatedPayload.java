package com.rishit.inventory.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderCreatedPayload(String customerId, List<Item> items) {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Item(String sku, int quantity) {
    }
}