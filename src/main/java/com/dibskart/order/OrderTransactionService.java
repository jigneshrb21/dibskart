package com.dibskart.order;

import com.dibskart.common.event.OrderConfirmedEvent;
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

    OrderTransactionService(
            OrderRepository orderRepository,
            ProductLookupService productLookupService,
            InventoryService inventoryService,
            OutboxService outboxService
    ) {
        this.orderRepository = orderRepository;
        this.productLookupService = productLookupService;
        this.inventoryService = inventoryService;
        this.outboxService = outboxService;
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
    OrderResponse createAndConfirmOrder(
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

        OrderEntity order = new OrderEntity(
                UUID.randomUUID(),
                product.id(),
                request.quantity(),
                product.priceCents(),
                totalPriceCents,
                product.currency(),
                idempotencyKey,
                requestHash
        );

        // Flush immediately so PostgreSQL enforces uk_orders_idempotency_key before touching inventory.
        orderRepository.saveAndFlush(order);

        // Deduct stock in the same database transaction; insufficient stock rolls back the order insert.
        inventoryService.deductStock(product.id(), request.quantity());

        order.confirm();
        OrderEntity saved = orderRepository.saveAndFlush(order);

        outboxService.enqueueOrderConfirmed(new OrderConfirmedEvent.Payload(
                saved.getId(),
                saved.getProductId(),
                saved.getQuantity(),
                saved.getUnitPriceCents(),
                saved.getTotalPriceCents(),
                saved.getCurrency(),
                saved.getStatus().name()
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
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
