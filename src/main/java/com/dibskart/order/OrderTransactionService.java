package com.dibskart.order;

import com.dibskart.common.event.PaymentRequestedEvent;
import com.dibskart.inventory.InventoryService;
import com.dibskart.outbox.OutboxService;
import com.dibskart.product.ProductLookupService;
import com.dibskart.product.ProductSnapshot;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
class OrderTransactionService {

    private final OrderRepository orderRepository;
    private final ProductLookupService productLookupService;
    private final InventoryService inventoryService;
    private final OutboxService outboxService;
    private final PaymentProperties paymentProperties;

    OrderTransactionService(
            OrderRepository orderRepository,
            ProductLookupService productLookupService,
            InventoryService inventoryService,
            OutboxService outboxService,
            PaymentProperties paymentProperties
    ) {
        if (paymentProperties.timeoutMs() <= 0) {
            throw new IllegalStateException("dibskart.payment.timeout-ms must be > 0");
        }
        this.orderRepository = orderRepository;
        this.productLookupService = productLookupService;
        this.inventoryService = inventoryService;
        this.outboxService = outboxService;
        this.paymentProperties = paymentProperties;
    }

    @Transactional(readOnly = true)
    Optional<OrderEntity> findByIdempotencyKey(String idempotencyKey) {
        return orderRepository.findByIdempotencyKey(idempotencyKey);
    }

    @Transactional(readOnly = true)
    OrderResponse getOrder(UUID orderId) {
        OrderEntity entity = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return toResponse(entity);
    }

    @Transactional
    OrderResponse createPendingOrder(
            String idempotencyKey,
            String requestHash,
            PlaceOrderRequest request
    ) {
        ProductSnapshot product = productLookupService.getRequiredProduct(request.productId());
        long totalPriceCents;
        try {
            totalPriceCents = Math.multiplyExact(product.priceCents(), (long) request.quantity());
        } catch (ArithmeticException ex) {
            throw new PriceOverflowException("Order total price exceeds supported range");
        }

        // Insert first using PostgreSQL clock so uk_orders_idempotency_key serializes concurrent retries
        // and payment_deadline_at is anchored to PostgreSQL NOW() before touching inventory.
        OrderEntity saved = orderRepository.insertPendingOrder(
                UUID.randomUUID(),
                product.id(),
                request.quantity(),
                product.priceCents(),
                totalPriceCents,
                product.currency(),
                idempotencyKey,
                requestHash,
                paymentProperties.timeoutMs()
        );

        // Reserve stock in the same database transaction; insufficient stock rolls back the order insert.
        inventoryService.deductStock(product.id(), request.quantity());

        outboxService.enqueuePaymentRequested(new PaymentRequestedEvent.Payload(
                saved.getId(),
                saved.getProductId(),
                saved.getQuantity(),
                saved.getTotalPriceCents(),
                saved.getCurrency(),
                saved.getPaymentDeadlineAt()
        ));

        return toResponse(saved);
    }

    OrderResponse toResponse(OrderEntity entity) {
        return new OrderResponse(
                entity.getId(),
                entity.getProductId(),
                entity.getQuantity(),
                entity.getUnitPriceCents(),
                entity.getTotalPriceCents(),
                entity.getCurrency(),
                entity.getStatus(),
                entity.getPaymentDeadlineAt(),
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
