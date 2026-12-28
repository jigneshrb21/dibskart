package com.dibskart.order;

import com.dibskart.common.event.PaymentRequestedEvent;
import com.dibskart.flashsale.FlashSaleService;
import com.dibskart.flashsale.FlashSaleStateConflictException;
import com.dibskart.inventory.InventoryService;
import com.dibskart.metrics.BusinessMetricsEvent;
import com.dibskart.outbox.OutboxService;
import com.dibskart.product.ProductLookupService;
import com.dibskart.product.ProductSnapshot;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Service
class OrderTransactionService {

    private final OrderRepository orderRepository;
    private final OrderItemRepository orderItemRepository;
    private final ProductLookupService productLookupService;
    private final InventoryService inventoryService;
    private final FlashSaleService flashSaleService;
    private final OutboxService outboxService;
    private final PaymentProperties paymentProperties;
    private final ApplicationEventPublisher eventPublisher;

    OrderTransactionService(
            OrderRepository orderRepository,
            OrderItemRepository orderItemRepository,
            ProductLookupService productLookupService,
            InventoryService inventoryService,
            FlashSaleService flashSaleService,
            OutboxService outboxService,
            PaymentProperties paymentProperties,
            ApplicationEventPublisher eventPublisher
    ) {
        if (paymentProperties.timeoutMs() <= 0) {
            throw new IllegalStateException("dibskart.payment.timeout-ms must be > 0");
        }
        this.orderRepository = orderRepository;
        this.orderItemRepository = orderItemRepository;
        this.productLookupService = productLookupService;
        this.inventoryService = inventoryService;
        this.flashSaleService = flashSaleService;
        this.outboxService = outboxService;
        this.paymentProperties = paymentProperties;
        this.eventPublisher = eventPublisher;
    }

    @Transactional(readOnly = true)
    Optional<OrderEntity> findByUserIdAndIdempotencyKey(UUID userId, String idempotencyKey) {
        return orderRepository.findByUserIdAndIdempotencyKey(userId, idempotencyKey);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    Optional<OrderResponse> findReplayOrderInCurrentTx(UUID userId, String idempotencyKey, String expectedRequestHash) {
        return orderRepository.findByUserIdAndIdempotencyKey(userId, idempotencyKey)
                .map(existing -> verifyAndMapReplay(existing, idempotencyKey, expectedRequestHash));
    }

    @Transactional(readOnly = true)
    Optional<OrderResponse> findReplayOrder(UUID userId, String idempotencyKey, String expectedRequestHash) {
        return orderRepository.findByUserIdAndIdempotencyKey(userId, idempotencyKey)
                .map(existing -> verifyAndMapReplay(existing, idempotencyKey, expectedRequestHash));
    }

    @Transactional(readOnly = true)
    OrderResponse getOrder(UUID userId, UUID orderId) {
        OrderEntity entity = orderRepository.findByIdAndUserId(orderId, userId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return toResponse(entity);
    }

    @Transactional(readOnly = true)
    OrderPageResponse listOrders(UUID userId, int page, int size) {
        Page<OrderEntity> ordersPage = orderRepository.findByUserIdOrderByCreatedAtDescIdDesc(
                userId,
                PageRequest.of(page, size)
        );
        List<OrderEntity> orderEntities = ordersPage.getContent();
        if (orderEntities.isEmpty()) {
            return new OrderPageResponse(
                    List.of(),
                    ordersPage.getNumber(),
                    ordersPage.getSize(),
                    ordersPage.getTotalElements(),
                    ordersPage.getTotalPages(),
                    ordersPage.hasNext(),
                    ordersPage.hasPrevious()
            );
        }

        List<UUID> orderIds = orderEntities.stream().map(OrderEntity::getId).toList();
        List<OrderItemEntity> allItems = orderItemRepository.findByOrderIdInOrderByOrderIdAscProductIdAsc(orderIds);
        Map<UUID, List<OrderItemEntity>> itemsByOrderId = new LinkedHashMap<>();
        for (OrderItemEntity item : allItems) {
            itemsByOrderId.computeIfAbsent(item.getOrderId(), ignored -> new ArrayList<>()).add(item);
        }

        List<OrderResponse> items = orderEntities.stream()
                .map(order -> toResponse(order, itemsByOrderId.getOrDefault(order.getId(), List.of())))
                .toList();

        return new OrderPageResponse(
                items,
                ordersPage.getNumber(),
                ordersPage.getSize(),
                ordersPage.getTotalElements(),
                ordersPage.getTotalPages(),
                ordersPage.hasNext(),
                ordersPage.hasPrevious()
        );
    }

    @Transactional
    OrderResponse createPendingOrder(
            UUID userId,
            String idempotencyKey,
            String requestHash,
            List<PlaceOrderRequest.OrderItemRequest> items
    ) {
        return createPendingOrderInCurrentTx(userId, idempotencyKey, requestHash, items);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    OrderResponse createPendingOrderInCurrentTx(
            UUID userId,
            String idempotencyKey,
            String requestHash,
            List<PlaceOrderRequest.OrderItemRequest> rawItems
    ) {
        if (userId == null) {
            throw new IllegalArgumentException("userId is required");
        }
        List<PlaceOrderRequest.OrderItemRequest> sortedItems = validateAndSortItems(rawItems);
        List<UUID> productIds = sortedItems.stream().map(PlaceOrderRequest.OrderItemRequest::productId).toList();
        Map<UUID, FlashSaleService.ActiveFlashSale> activeSales = flashSaleService.findActiveSalesByProductId(productIds);

        List<PricedLine> lines = new ArrayList<>(sortedItems.size());
        String currency = null;
        long totalPriceCents = 0L;
        int totalQuantity = 0;

        for (PlaceOrderRequest.OrderItemRequest item : sortedItems) {
            ProductSnapshot product = productLookupService.getRequiredProduct(item.productId());
            if (currency == null) {
                currency = product.currency();
            } else if (!currency.equals(product.currency())) {
                throw new MixedCurrencyOrderException(currency, product.currency());
            }

            FlashSaleService.ActiveFlashSale activeSale = activeSales.get(product.id());
            long effectiveUnitPriceCents = activeSale != null ? activeSale.salePriceCents() : product.priceCents();
            UUID flashSaleId = activeSale != null ? activeSale.saleId() : null;
            Integer perUserLimit = activeSale != null ? activeSale.perUserLimit() : null;

            long lineTotalCents;
            try {
                lineTotalCents = Math.multiplyExact(effectiveUnitPriceCents, (long) item.quantity());
                totalPriceCents = Math.addExact(totalPriceCents, lineTotalCents);
                totalQuantity = Math.addExact(totalQuantity, item.quantity());
            } catch (ArithmeticException ex) {
                throw new PriceOverflowException("Order total price or quantity exceeds supported range");
            }

            lines.add(new PricedLine(
                    product.id(),
                    item.quantity(),
                    effectiveUnitPriceCents,
                    lineTotalCents,
                    product.currency(),
                    flashSaleId,
                    perUserLimit
            ));
        }

        // Insert order first using PostgreSQL clock so uk_orders_user_id_idempotency_key serializes concurrent
        // retries per user and payment_deadline_at is anchored to PostgreSQL NOW() before touching sales/inventory.
        UUID orderId = UUID.randomUUID();
        OrderEntity savedOrder = orderRepository.insertPendingOrder(
                orderId,
                userId,
                totalQuantity,
                totalPriceCents,
                currency,
                idempotencyKey,
                requestHash,
                paymentProperties.timeoutMs()
        );

        boolean hasRegularPricedLine = lines.stream().anyMatch(line -> line.flashSaleId() == null);
        if (hasRegularPricedLine) {
            Map<UUID, FlashSaleService.ActiveFlashSale> recheckedActive =
                    flashSaleService.findActiveSalesByProductId(productIds);
            for (PricedLine line : lines) {
                if (line.flashSaleId() == null && recheckedActive.containsKey(line.productId())) {
                    throw new FlashSaleStateConflictException(line.productId());
                }
            }
        }

        // Strict global lock order across all transactions:
        // 1) flash_sales (ascending productId.toString())
        // 2) flash_sale_user_purchases (ascending flashSaleId.toString())
        // 3) inventory (ascending productId.toString())
        for (PricedLine line : lines) {
            if (line.flashSaleId() != null) {
                flashSaleService.reserveSaleStock(line.productId(), line.flashSaleId(), line.quantity());
            }
        }

        lines.stream()
                .filter(line -> line.flashSaleId() != null)
                .sorted(Comparator.comparing(line -> line.flashSaleId().toString()))
                .forEach(line -> flashSaleService.reserveUserAllowance(
                        line.flashSaleId(),
                        line.productId(),
                        userId,
                        line.quantity(),
                        line.perUserLimit()
                ));

        for (PricedLine line : lines) {
            inventoryService.deductStock(line.productId(), line.quantity());
        }

        List<OrderItemEntity> savedItems = new ArrayList<>(lines.size());
        for (PricedLine line : lines) {
            savedItems.add(orderItemRepository.insertOrderItem(
                    UUID.randomUUID(),
                    savedOrder.getId(),
                    line.productId(),
                    line.quantity(),
                    line.unitPriceCents(),
                    line.lineTotalCents(),
                    line.currency(),
                    line.flashSaleId()
            ));
        }

        List<PaymentRequestedEvent.Payload.Item> eventItems = lines.stream()
                .map(line -> new PaymentRequestedEvent.Payload.Item(
                        line.productId(),
                        line.quantity(),
                        line.unitPriceCents(),
                        line.lineTotalCents()
                ))
                .toList();

        outboxService.enqueuePaymentRequested(new PaymentRequestedEvent.Payload(
                savedOrder.getId(),
                lines.size() == 1 ? lines.get(0).productId() : null,
                savedOrder.getTotalQuantity(),
                savedOrder.getTotalPriceCents(),
                savedOrder.getCurrency(),
                savedOrder.getPaymentDeadlineAt(),
                eventItems
        ));
        eventPublisher.publishEvent(new BusinessMetricsEvent.OrderOutcomeRecorded("placed"));

        return toResponse(savedOrder, savedItems);
    }

    OrderResponse verifyAndMapReplay(OrderEntity existing, String idempotencyKey, String requestHash) {
        if (!existing.getRequestHash().equals(requestHash)) {
            throw new IdempotencyConflictException(idempotencyKey);
        }
        return toResponse(existing);
    }

    OrderResponse toResponse(OrderEntity entity) {
        List<OrderItemEntity> itemEntities = orderItemRepository.findByOrderIdOrderByProductIdAsc(entity.getId());
        return toResponse(entity, itemEntities);
    }

    private OrderResponse toResponse(OrderEntity entity, List<OrderItemEntity> itemEntities) {
        List<OrderResponse.OrderItemResponse> itemResponses = itemEntities.stream()
                .sorted(Comparator.comparing(item -> item.getProductId().toString()))
                .map(item -> new OrderResponse.OrderItemResponse(
                        item.getProductId(),
                        item.getQuantity(),
                        item.getUnitPriceCents(),
                        item.getLineTotalCents(),
                        item.getCurrency()
                ))
                .toList();
        return new OrderResponse(
                entity.getId(),
                entity.getUserId(),
                itemResponses,
                entity.getTotalQuantity(),
                entity.getTotalPriceCents(),
                entity.getCurrency(),
                entity.getStatus(),
                entity.getPaymentDeadlineAt(),
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }

    private List<PlaceOrderRequest.OrderItemRequest> validateAndSortItems(
            List<PlaceOrderRequest.OrderItemRequest> rawItems
    ) {
        if (rawItems == null || rawItems.isEmpty()) {
            throw new InvalidOrderRequestException("Order must contain at least one item");
        }
        if (rawItems.size() > OrderService.MAX_DISTINCT_ITEMS_PER_ORDER) {
            throw new InvalidOrderRequestException(
                    "Order cannot contain more than " + OrderService.MAX_DISTINCT_ITEMS_PER_ORDER + " distinct items"
            );
        }

        Set<UUID> seenProductIds = new HashSet<>();
        for (PlaceOrderRequest.OrderItemRequest item : rawItems) {
            if (item == null || item.productId() == null || item.quantity() == null) {
                throw new InvalidOrderRequestException("Each order item requires productId and quantity");
            }
            if (item.quantity() < 1 || item.quantity() > OrderService.MAX_ORDER_QUANTITY) {
                throw new InvalidOrderRequestException("Order item quantity out of allowed bounds: " + item.quantity());
            }
            if (!seenProductIds.add(item.productId())) {
                throw new InvalidOrderRequestException("Duplicate productId in order items: " + item.productId());
            }
        }

        return rawItems.stream()
                .sorted(Comparator.comparing(item -> item.productId().toString()))
                .toList();
    }

    private record PricedLine(
            UUID productId,
            int quantity,
            long unitPriceCents,
            long lineTotalCents,
            String currency,
            UUID flashSaleId,
            Integer perUserLimit
    ) {
    }
}
