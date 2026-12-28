package com.dibskart.notification;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.OrderNotificationEvent;
import com.dibskart.metrics.DibskartMetrics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationServiceUnitTest {

    @Mock
    private NotificationTransactionService transactionService;

    @Mock
    private NotificationSender notificationSender;

    @Mock
    private DibskartMetrics metrics;

    private NotificationService service;

    @BeforeEach
    void setUp() {
        service = new NotificationService(transactionService, notificationSender, metrics);
    }

    @Test
    void savesFirstThenDeliversOutsideTransactionWithEventIdAndMarksDelivered() {
        UUID eventId = UUID.randomUUID();
        UUID notificationId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant occurredAt = Instant.now();

        OrderNotificationEvent event = new OrderNotificationEvent(
                eventId,
                OrderNotificationEvent.EVENT_TYPE,
                OrderNotificationEvent.AGGREGATE_TYPE,
                orderId,
                occurredAt,
                new OrderNotificationEvent.Payload(orderId, userId, "ORDER_CONFIRMED", 2500L, "USD", null)
        );
        NotificationSender.NotificationMessage message = new NotificationSender.NotificationMessage(
                eventId, notificationId, orderId, userId, NotificationType.ORDER_CONFIRMED,
                "Order confirmed", "Order " + orderId + " for 25.00 USD has been confirmed.", occurredAt
        );
        when(transactionService.saveIfAbsentOrPendingDelivery(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(Optional.of(message));

        service.handleOrderNotificationEvent(event);

        InOrder ordered = inOrder(transactionService, notificationSender);
        ordered.verify(transactionService).saveIfAbsentOrPendingDelivery(
                eventId, orderId, userId, NotificationType.ORDER_CONFIRMED,
                "Order confirmed", "Order " + orderId + " for 25.00 USD has been confirmed.", occurredAt
        );
        ordered.verify(notificationSender).send(message);
        ordered.verify(transactionService).markDelivered(eventId);
        assertThat(message.eventId()).isEqualTo(eventId);
    }

    @Test
    void skipsSenderWhenAlreadyDelivered() {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        OrderNotificationEvent event = new OrderNotificationEvent(
                eventId,
                OrderNotificationEvent.EVENT_TYPE,
                OrderNotificationEvent.AGGREGATE_TYPE,
                orderId,
                Instant.now(),
                new OrderNotificationEvent.Payload(orderId, userId, "ORDER_CANCELLED", 1500L, "USD", "DECLINED")
        );
        when(transactionService.saveIfAbsentOrPendingDelivery(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(Optional.empty());

        service.handleOrderNotificationEvent(event);

        verify(notificationSender, never()).send(any());
        verify(transactionService, never()).markDelivered(any());
    }

    @Test
    void deliveryFailureLeavesRowSavedWithoutMarkingDeliveredAndPropagatesForRetry() {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant occurredAt = Instant.now();
        OrderNotificationEvent event = new OrderNotificationEvent(
                eventId,
                OrderNotificationEvent.EVENT_TYPE,
                OrderNotificationEvent.AGGREGATE_TYPE,
                orderId,
                occurredAt,
                new OrderNotificationEvent.Payload(orderId, userId, "REFUND_COMPLETED", 1000L, "USD", "EXPIRED")
        );
        NotificationSender.NotificationMessage message = new NotificationSender.NotificationMessage(
                eventId, UUID.randomUUID(), orderId, userId, NotificationType.REFUND_COMPLETED,
                "Refund completed", "Refund", occurredAt
        );
        when(transactionService.saveIfAbsentOrPendingDelivery(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(Optional.of(message));
        doThrow(new IllegalStateException("Simulated delivery error")).when(notificationSender).send(message);

        assertThatThrownBy(() -> service.handleOrderNotificationEvent(event))
                .isInstanceOf(IllegalStateException.class);
        verify(transactionService, never()).markDelivered(any());
    }

    @Test
    void invalidPayloadThrowsNonRetryableAndPaginationRejectsInvalidBounds() {
        UUID orderId = UUID.randomUUID();
        OrderNotificationEvent invalid = new OrderNotificationEvent(
                UUID.randomUUID(),
                OrderNotificationEvent.EVENT_TYPE,
                OrderNotificationEvent.AGGREGATE_TYPE,
                orderId,
                Instant.now(),
                new OrderNotificationEvent.Payload(orderId, null, "ORDER_CONFIRMED", 1000L, "USD", null)
        );
        assertThatThrownBy(() -> service.handleOrderNotificationEvent(invalid))
                .isInstanceOf(NonRetryableMessageException.class);

        UUID userId = UUID.randomUUID();
        assertThatThrownBy(() -> service.listNotifications(userId, -1, 20))
                .isInstanceOf(InvalidNotificationQueryException.class);
        assertThatThrownBy(() -> service.listNotifications(userId, 0, 101))
                .isInstanceOf(InvalidNotificationQueryException.class);
        assertThatThrownBy(() -> service.listNotifications(userId, Integer.MAX_VALUE, 20))
                .isInstanceOf(InvalidNotificationQueryException.class);
    }
}
