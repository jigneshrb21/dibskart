package com.dibskart.order;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.common.event.OrderNotificationEvent;
import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentRefundRequestedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.dibskart.flashsale.FlashSaleService;
import com.dibskart.inventory.InventoryService;
import com.dibskart.metrics.BusinessMetricsEvent;
import com.dibskart.outbox.OutboxService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

@Service
public class OrderSagaService {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaService.class);

    private final OrderRepository orderRepository;
    private final OrderItemRepository orderItemRepository;
    private final SagaProcessedEventRepository processedEventRepository;
    private final InventoryService inventoryService;
    private final FlashSaleService flashSaleService;
    private final OutboxService outboxService;
    private final ApplicationEventPublisher eventPublisher;

    OrderSagaService(
            OrderRepository orderRepository,
            OrderItemRepository orderItemRepository,
            SagaProcessedEventRepository processedEventRepository,
            InventoryService inventoryService,
            FlashSaleService flashSaleService,
            OutboxService outboxService,
            ApplicationEventPublisher eventPublisher
    ) {
        this.orderRepository = orderRepository;
        this.orderItemRepository = orderItemRepository;
        this.processedEventRepository = processedEventRepository;
        this.inventoryService = inventoryService;
        this.flashSaleService = flashSaleService;
        this.outboxService = outboxService;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public void handlePaymentSucceeded(PaymentSucceededEvent event) {
        var payload = event.payload();
        if (payload == null
                || payload.orderId() == null
                || payload.paymentId() == null
                || payload.amountCents() <= 0
                || payload.currency() == null
                || payload.currency().trim().length() != 3) {
            throw new NonRetryableMessageException("Invalid PaymentSucceeded payload for event " + event.eventId());
        }

        int recorded = processedEventRepository.insertIfAbsent(
                event.eventId(),
                payload.orderId(),
                PaymentSucceededEvent.EVENT_TYPE
        );
        if (recorded == 0) {
            log.debug("Ignoring duplicate PaymentSucceeded event {}", event.eventId());
            return;
        }

        Optional<OrderEntity> confirmed = orderRepository.confirmIfPendingBeforeDeadline(payload.orderId());
        if (confirmed.isPresent()) {
            OrderEntity order = confirmed.get();
            List<OrderItemEntity> items = orderItemRepository.findByOrderIdOrderByProductIdAsc(order.getId());
            List<OrderConfirmedEvent.Payload.Item> eventItems = items.stream()
                    .map(item -> new OrderConfirmedEvent.Payload.Item(
                            item.getProductId(),
                            item.getQuantity(),
                            item.getUnitPriceCents(),
                            item.getLineTotalCents()
                    ))
                    .toList();

            UUID singleProductId = items.size() == 1 ? items.get(0).getProductId() : null;
            Long singleUnitPriceCents = items.size() == 1 ? items.get(0).getUnitPriceCents() : null;

            outboxService.enqueueOrderConfirmed(new OrderConfirmedEvent.Payload(
                    order.getId(),
                    singleProductId,
                    order.getTotalQuantity(),
                    singleUnitPriceCents,
                    order.getTotalPriceCents(),
                    order.getCurrency(),
                    order.getStatus().name(),
                    eventItems
            ));
            enqueueOrderNotificationIfOwned(
                    order.getId(),
                    order.getUserId(),
                    "ORDER_CONFIRMED",
                    order.getTotalPriceCents(),
                    order.getCurrency(),
                    null
            );
            eventPublisher.publishEvent(new BusinessMetricsEvent.OrderOutcomeRecorded("confirmed"));
            return;
        }

        // If the deadline already passed before the expiry scheduler ran, expire, release stock,
        // and request a refund atomically in this single transaction.
        Optional<OrderEntity> expiredNow = orderRepository.expireIfPendingPastDeadline(payload.orderId());
        if (expiredNow.isPresent()) {
            OrderEntity order = expiredNow.get();
            releaseOrderItemsStock(order.getId(), order.getUserId());
            outboxService.enqueuePaymentRefundRequested(new PaymentRefundRequestedEvent.Payload(
                    order.getId(),
                    payload.amountCents(),
                    payload.currency(),
                    "PAYMENT_SUCCEEDED_AFTER_DEADLINE"
            ));
            enqueueOrderNotificationIfOwned(
                    order.getId(),
                    order.getUserId(),
                    "ORDER_EXPIRED",
                    order.getTotalPriceCents(),
                    order.getCurrency(),
                    "PAYMENT_SUCCEEDED_AFTER_DEADLINE"
            );
            eventPublisher.publishEvent(new BusinessMetricsEvent.OrderOutcomeRecorded("expired"));
            return;
        }

        String currentStatus = orderRepository.findStatusById(payload.orderId())
                .orElseThrow(() -> new NonRetryableMessageException(
                        "Order not found for PaymentSucceeded: " + payload.orderId()
                ));

        if (OrderStatus.EXPIRED.name().equals(currentStatus)
                || OrderStatus.CANCELLED.name().equals(currentStatus)) {
            outboxService.enqueuePaymentRefundRequested(new PaymentRefundRequestedEvent.Payload(
                    payload.orderId(),
                    payload.amountCents(),
                    payload.currency(),
                    "PAYMENT_SUCCEEDED_AFTER_ORDER_" + currentStatus
            ));
        }
    }

    @Transactional
    public void handlePaymentFailed(PaymentFailedEvent event) {
        var payload = event.payload();
        if (payload == null || payload.orderId() == null || payload.paymentId() == null) {
            throw new NonRetryableMessageException("Invalid PaymentFailed payload for event " + event.eventId());
        }

        int recorded = processedEventRepository.insertIfAbsent(
                event.eventId(),
                payload.orderId(),
                PaymentFailedEvent.EVENT_TYPE
        );
        if (recorded == 0) {
            log.debug("Ignoring duplicate PaymentFailed event {}", event.eventId());
            return;
        }

        Optional<OrderEntity> cancelled = orderRepository.cancelIfPending(payload.orderId());
        if (cancelled.isPresent()) {
            OrderEntity order = cancelled.get();
            releaseOrderItemsStock(order.getId(), order.getUserId());
            enqueueOrderNotificationIfOwned(
                    order.getId(),
                    order.getUserId(),
                    "ORDER_CANCELLED",
                    order.getTotalPriceCents(),
                    order.getCurrency(),
                    payload.reason()
            );
            eventPublisher.publishEvent(new BusinessMetricsEvent.OrderOutcomeRecorded("cancelled"));
            return;
        }

        if (orderRepository.findStatusById(payload.orderId()).isEmpty()) {
            throw new NonRetryableMessageException(
                    "Order not found for PaymentFailed: " + payload.orderId()
            );
        }
    }

    @Transactional
    public int expireTimedOutOrders(int batchSize) {
        List<OrderEntity> expiredOrders = orderRepository.expireTimedOutBatch(batchSize);
        if (expiredOrders.isEmpty()) {
            return 0;
        }

        Map<UUID, UUID> orderUserById = new HashMap<>(expiredOrders.size());
        List<UUID> orderIds = new ArrayList<>(expiredOrders.size());
        for (OrderEntity order : expiredOrders) {
            orderIds.add(order.getId());
            if (order.getUserId() != null) {
                orderUserById.put(order.getId(), order.getUserId());
            }
        }
        List<OrderItemEntity> items = orderItemRepository.findByOrderIdInOrderByOrderIdAscProductIdAsc(orderIds);

        releaseResourcesForItems(items, orderUserById);
        for (OrderEntity order : expiredOrders) {
            enqueueOrderNotificationIfOwned(
                    order.getId(),
                    order.getUserId(),
                    "ORDER_EXPIRED",
                    order.getTotalPriceCents(),
                    order.getCurrency(),
                    "PAYMENT_DEADLINE_EXPIRED"
            );
            eventPublisher.publishEvent(new BusinessMetricsEvent.OrderOutcomeRecorded("expired"));
        }
        return expiredOrders.size();
    }

    private void enqueueOrderNotificationIfOwned(
            UUID orderId,
            UUID userId,
            String notificationType,
            long amountCents,
            String currency,
            String reason
    ) {
        if (userId == null) {
            return;
        }
        outboxService.enqueueOrderNotification(new OrderNotificationEvent.Payload(
                orderId,
                userId,
                notificationType,
                amountCents,
                currency,
                reason
        ));
    }

    private void releaseOrderItemsStock(UUID orderId, UUID userId) {
        List<OrderItemEntity> items = orderItemRepository.findByOrderIdOrderByProductIdAsc(orderId);
        Map<UUID, UUID> orderUserById = userId != null ? Map.of(orderId, userId) : Map.of();
        releaseResourcesForItems(items, orderUserById);
    }

    private void releaseResourcesForItems(List<OrderItemEntity> items, Map<UUID, UUID> orderUserById) {
        Map<SaleReleaseKey, Integer> flashSaleReleases = new TreeMap<>(
                Comparator.comparing((SaleReleaseKey key) -> key.productId().toString())
                        .thenComparing(key -> key.flashSaleId().toString())
        );
        Map<UserSaleReleaseKey, Integer> userPurchaseReleases = new TreeMap<>(
                Comparator.comparing((UserSaleReleaseKey key) -> key.flashSaleId().toString())
                        .thenComparing(key -> key.userId().toString())
        );
        Map<UUID, Integer> stockReleases = new TreeMap<>(Comparator.comparing(UUID::toString));

        for (OrderItemEntity item : items) {
            if (item.getFlashSaleId() != null) {
                UUID orderUserId = orderUserById.get(item.getOrderId());
                if (orderUserId == null) {
                    throw new IllegalStateException(
                            "Missing userId while releasing flash sale reservation for order " + item.getOrderId()
                    );
                }
                flashSaleReleases.merge(
                        new SaleReleaseKey(item.getProductId(), item.getFlashSaleId()),
                        item.getQuantity(),
                        Integer::sum
                );
                userPurchaseReleases.merge(
                        new UserSaleReleaseKey(item.getFlashSaleId(), orderUserId),
                        item.getQuantity(),
                        Integer::sum
                );
            }
            stockReleases.merge(item.getProductId(), item.getQuantity(), Integer::sum);
        }

        // Strict global lock order across all transactions:
        // 1) flash_sales (productId, flashSaleId)
        // 2) flash_sale_user_purchases (flashSaleId, userId)
        // 3) inventory (productId)
        for (Map.Entry<SaleReleaseKey, Integer> entry : flashSaleReleases.entrySet()) {
            flashSaleService.releaseSaleStock(entry.getKey().flashSaleId(), entry.getValue());
        }
        for (Map.Entry<UserSaleReleaseKey, Integer> entry : userPurchaseReleases.entrySet()) {
            flashSaleService.releaseUserAllowance(
                    entry.getKey().flashSaleId(),
                    entry.getKey().userId(),
                    entry.getValue()
            );
        }
        for (Map.Entry<UUID, Integer> entry : stockReleases.entrySet()) {
            inventoryService.releaseStock(entry.getKey(), entry.getValue());
        }
    }

    private record SaleReleaseKey(UUID productId, UUID flashSaleId) {
    }

    private record UserSaleReleaseKey(UUID flashSaleId, UUID userId) {
    }
}
