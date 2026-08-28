package com.rishit.inventory.domain;

import jakarta.persistence.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;

@Entity
@Table(name = "stock_reservations")
public class StockReservation {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "reservation_seq")
    @SequenceGenerator(name = "reservation_seq",
            sequenceName = "stock_reservations_seq",
            allocationSize = 50)
    private Long id;

    @Column(name = "order_id", nullable = false, length = 64)
    private String orderId;

    @Column(nullable = false, length = 64)
    private String sku;

    @Column(name = "bucket_id", nullable = false)
    private short bucketId;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private ReservationStatus status;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "released_at")
    private Instant releasedAt;

    protected StockReservation() {
    }

    public StockReservation(String orderId, String sku, short bucketId, int quantity) {
        this.orderId = orderId;
        this.sku = sku;
        this.bucketId = bucketId;
        this.quantity = quantity;
        this.status = ReservationStatus.RESERVED;
    }

    public void markReleased() {
        this.status = ReservationStatus.RELEASED;
        this.releasedAt = Instant.now();
    }

    public boolean isReserved() {
        return status == ReservationStatus.RESERVED;
    }

    public Long getId() { return id; }
    public String getOrderId() { return orderId; }
    public String getSku() { return sku; }
    public short getBucketId() { return bucketId; }
    public int getQuantity() { return quantity; }
    public ReservationStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getReleasedAt() { return releasedAt; }
}