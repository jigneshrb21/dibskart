package com.dibskart.flashsale;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@IdClass(FlashSaleUserPurchaseId.class)
@Table(name = "flash_sale_user_purchases")
class FlashSaleUserPurchaseEntity {

    @Id
    @Column(name = "flash_sale_id", nullable = false, updatable = false)
    private UUID flashSaleId;

    @Id
    @Column(name = "user_id", nullable = false, updatable = false)
    private UUID userId;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected FlashSaleUserPurchaseEntity() {
    }

    UUID getFlashSaleId() {
        return flashSaleId;
    }

    UUID getUserId() {
        return userId;
    }

    int getReservedQuantity() {
        return reservedQuantity;
    }

    Instant getCreatedAt() {
        return createdAt;
    }

    Instant getUpdatedAt() {
        return updatedAt;
    }
}
