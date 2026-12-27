package com.dibskart.flashsale;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "flash_sales")
class FlashSaleEntity {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "product_id", nullable = false, updatable = false)
    private UUID productId;

    @Column(name = "sale_price_cents", nullable = false, updatable = false)
    private long salePriceCents;

    @Column(name = "currency", nullable = false, updatable = false, length = 3)
    private String currency;

    @Column(name = "starts_at", nullable = false, updatable = false)
    private Instant startsAt;

    @Column(name = "ends_at", nullable = false, updatable = false)
    private Instant endsAt;

    @Column(name = "sale_quantity", nullable = false, updatable = false)
    private int saleQuantity;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    @Column(name = "per_user_limit", nullable = false, updatable = false)
    private int perUserLimit;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected FlashSaleEntity() {
    }

    UUID getId() {
        return id;
    }

    UUID getProductId() {
        return productId;
    }

    long getSalePriceCents() {
        return salePriceCents;
    }

    String getCurrency() {
        return currency;
    }

    Instant getStartsAt() {
        return startsAt;
    }

    Instant getEndsAt() {
        return endsAt;
    }

    int getSaleQuantity() {
        return saleQuantity;
    }

    int getReservedQuantity() {
        return reservedQuantity;
    }

    int getPerUserLimit() {
        return perUserLimit;
    }

    Instant getCreatedAt() {
        return createdAt;
    }

    Instant getUpdatedAt() {
        return updatedAt;
    }
}
