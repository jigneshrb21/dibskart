package com.dibskart.order;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentRefundRequestedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.dibskart.inventory.InventoryService;
import com.dibskart.outbox.OutboxService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Comparator;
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
    private final OutboxService outboxService;

    OrderSagaService(
            OrderRepository orderRepository,
            OrderItemRepository orderItemRepository,
            SagaProcessedEventRepository processedEventRepository,
            InventoryService inventoryService,
            OutboxService outboxService
    ) {
        this.orderRepository = orderRepository;
        this.orderItemRepository = orderItemRepository;
        this.processedEventRepository = processedEventRepository;
        this.inventoryService = inventoryService;
        this.outboxService = outboxService;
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
            return;
        }

        // If the deadline already passed before the expiry scheduler ran, expire, release stock,
        // and request a refund atomically in this single transaction.
        Optional<OrderEntity> expiredNow = orderRepository.expireIfPendingPastDeadline(payload.orderId());
        if (expiredNow.isPresent()) {
            OrderEntity order = expiredNow.get();
            releaseOrderItemsStock(order.getId());
            outboxService.enqueuePaymentRefundRequested(new PaymentRefundRequestedEvent.Payload(
                    order.getId(),
                    payload.amountCents(),
                    payload.currency(),
                    "PAYMENT_SUCCEEDED_AFTER_DEADLINE"
            ));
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
            releaseOrderItemsStock(cancelled.get().getId());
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

        List<UUID> orderIds = expiredOrders.stream().map(OrderEntity::getId).toList();
        List<OrderItemEntity> items = orderItemRepository.findByOrderIdInOrderByOrderIdAscProductIdAsc(orderIds);

        // Aggregate and lock inventory rows in deterministic ascending productId.toString() order to avoid deadlocks.
        Map<UUID, Integer> stockToReleaseByProduct = new TreeMap<>(Comparator.comparing(UUID::toString));
        for (OrderItemEntity item : items) {
            stockToReleaseByProduct.merge(item.getProductId(), item.getQuantity(), Integer::sum);
        }
        for (Map.Entry<UUID, Integer> entry : stockToReleaseByProduct.entrySet()) {
            inventoryService.releaseStock(entry.getKey(), entry.getValue());
        }
        return expiredOrders.size();
    }

    private void releaseOrderItemsStock(UUID orderId) {
        List<OrderItemEntity> items = orderItemRepository.findByOrderIdOrderByProductIdAsc(orderId).stream()
                .sorted(Comparator.comparing(item -> item.getProductId().toString()))
                .toList();
        for (OrderItemEntity item : items) {
            inventoryService.releaseStock(item.getProductId(), item.getQuantity());
        }
    }
}
