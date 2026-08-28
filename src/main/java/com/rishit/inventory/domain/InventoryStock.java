package com.rishit.inventory.domain;

import jakarta.persistence.*;

@Entity
@Table(name = "inventory_stock")
public class InventoryStock {

    @EmbeddedId
    private StockBucketId id;

    @Column(name = "available_quantity", nullable = false)
    private int availableQuantity;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    protected InventoryStock() {
    }

    public InventoryStock(StockBucketId id, int availableQuantity) {
        this.id = id;
        this.availableQuantity = availableQuantity;
        this.reservedQuantity = 0;
    }

    public StockBucketId getId() { return id; }
    public int getAvailableQuantity() { return availableQuantity; }
    public int getReservedQuantity() { return reservedQuantity; }
}