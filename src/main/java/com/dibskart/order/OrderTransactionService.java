package com.dibskart.order;

import com.dibskart.inventory.InventoryService;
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

    OrderTransactionService(
            OrderRepository orderRepository,
            ProductLookupService productLookupService,
            InventoryService inventoryService
    ) {
        this.orderRepository = orderRepository;
        this.productLookupService = productLookupService;
        this.inventoryService = inventoryService;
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
