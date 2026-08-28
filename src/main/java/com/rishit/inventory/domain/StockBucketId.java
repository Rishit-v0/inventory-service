package com.rishit.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.util.Objects;

@Embeddable
public class StockBucketId implements Serializable {

    @Column(name = "sku", length = 64)
    private String sku;

    @Column(name = "bucket_id")
    private short bucketId;

    protected StockBucketId() {
    }

    public StockBucketId(String sku, short bucketId) {
        this.sku = sku;
        this.bucketId = bucketId;
    }

    public String getSku() { return sku; }
    public short getBucketId() { return bucketId; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof StockBucketId that)) return false;
        return bucketId == that.bucketId && Objects.equals(sku, that.sku);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sku, bucketId);
    }
}