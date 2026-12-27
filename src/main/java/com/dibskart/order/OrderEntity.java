package com.dibskart.order;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

@Entity
@Table(name = "orders")
class OrderEntity {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "user_id", updatable = false)
    private UUID userId;

    @Column(name = "product_id", nullable = false, updatable = false)
    private UUID productId;

    @Column(name = "quantity", nullable = false, updatable = false)
    private int quantity;

    @Column(name = "unit_price_cents", nullable = false, updatable = false)
    private long unitPriceCents;

    @Column(name = "total_price_cents", nullable = false, updatable = false)
    private long totalPriceCents;

    @Column(name = "currency", nullable = false, updatable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private OrderStatus status;

    @Column(name = "idempotency_key", nullable = false, updatable = false, length = 128, unique = true)
    private String idempotencyKey;

    @Column(name = "request_hash", nullable = false, updatable = false, length = 64)
    private String requestHash;

    @Column(name = "payment_deadline_at")
    private Instant paymentDeadlineAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected OrderEntity() {
    }

    OrderEntity(
            UUID id,
            UUID userId,
            UUID productId,
            int quantity,
            long unitPriceCents,
            long totalPriceCents,
            String currency,
            String idempotencyKey,
            String requestHash,
            Instant paymentDeadlineAt
    ) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        this.id = id;
        this.userId = userId;
        this.productId = productId;
        this.quantity = quantity;
        this.unitPriceCents = unitPriceCents;
        this.totalPriceCents = totalPriceCents;
        this.currency = currency;
        this.status = OrderStatus.PENDING_PAYMENT;
        this.idempotencyKey = idempotencyKey;
        this.requestHash = requestHash;
        this.paymentDeadlineAt = paymentDeadlineAt;
        this.createdAt = now;
        this.updatedAt = now;
    }

    void confirm() {
        this.status = this.status.transitionTo(OrderStatus.CONFIRMED);
        this.updatedAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    Instant getPaymentDeadlineAt() {
        return paymentDeadlineAt;
    }

    UUID getId() {
        return id;
    }

    UUID getUserId() {
        return userId;
    }

    UUID getProductId() {
        return productId;
    }

    int getQuantity() {
        return quantity;
    }

    long getUnitPriceCents() {
        return unitPriceCents;
    }

    long getTotalPriceCents() {
        return totalPriceCents;
    }

    String getCurrency() {
        return currency;
    }

    OrderStatus getStatus() {
        return status;
    }

    String getIdempotencyKey() {
        return idempotencyKey;
    }

    String getRequestHash() {
        return requestHash;
    }

    Instant getCreatedAt() {
        return createdAt;
    }

    Instant getUpdatedAt() {
        return updatedAt;
    }
}
