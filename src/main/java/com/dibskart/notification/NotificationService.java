package com.dibskart.notification;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.OrderNotificationEvent;
import com.dibskart.metrics.DibskartMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

@Service
public class NotificationService {

    public static final int DEFAULT_PAGE_SIZE = 20;
    public static final int MAX_PAGE_SIZE = 100;
    public static final int MAX_PAGE_OFFSET = 10_000;

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationTransactionService transactionService;
    private final NotificationSender notificationSender;
    private final DibskartMetrics metrics;

    NotificationService(
            NotificationTransactionService transactionService,
            NotificationSender notificationSender,
            DibskartMetrics metrics
    ) {
        this.transactionService = transactionService;
        this.notificationSender = notificationSender;
        this.metrics = metrics;
    }

    public void handleOrderNotificationEvent(OrderNotificationEvent event) {
        if (event == null
                || event.eventId() == null
                || event.aggregateId() == null
                || event.occurredAt() == null
                || !OrderNotificationEvent.EVENT_TYPE.equals(event.eventType())
                || event.payload() == null) {
            throw new NonRetryableMessageException("Invalid OrderNotificationEvent envelope");
        }

        var payload = event.payload();
        if (payload.orderId() == null
                || payload.userId() == null
                || payload.notificationType() == null
                || payload.amountCents() <= 0
                || payload.currency() == null
                || payload.currency().trim().length() != 3) {
            throw new NonRetryableMessageException("Invalid OrderNotificationEvent payload for event " + event.eventId());
        }

        NotificationType type;
        try {
            type = NotificationType.valueOf(payload.notificationType().trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            throw new NonRetryableMessageException(
                    "Unsupported notificationType '" + payload.notificationType() + "' for event " + event.eventId(),
                    ex
            );
        }

        String normalizedCurrency = payload.currency().trim().toUpperCase(Locale.ROOT);
        String title = buildTitle(type);
        String message = buildMessage(type, payload.orderId(), payload.amountCents(), normalizedCurrency, payload.reason());

        Optional<NotificationSender.NotificationMessage> pendingDelivery =
                transactionService.saveIfAbsentOrPendingDelivery(
                        event.eventId(),
                        payload.orderId(),
                        payload.userId(),
                        type,
                        title,
                        message,
                        event.occurredAt()
                );

        if (pendingDelivery.isEmpty()) {
            log.debug("Skipping already-delivered notification event {}", event.eventId());
            return;
        }

        // Deliver outside any database transaction; failures retry via Kafka and leave delivered_at NULL.
        try {
            notificationSender.send(pendingDelivery.get());
        } catch (RuntimeException ex) {
            metrics.recordNotificationDeliveryFailure(type.name());
            throw ex;
        }
        transactionService.markDelivered(event.eventId());
    }

    public NotificationPageResponse listNotifications(UUID userId, int page, int size) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        if (page < 0) {
            throw new InvalidNotificationQueryException("page must be >= 0");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new InvalidNotificationQueryException("size must be between 1 and " + MAX_PAGE_SIZE);
        }
        long offset = (long) page * (long) size;
        if (offset > MAX_PAGE_OFFSET) {
            throw new InvalidNotificationQueryException(
                    "Requested page offset (" + offset + ") exceeds maximum allowed depth of " + MAX_PAGE_OFFSET
            );
        }
        return transactionService.listNotifications(userId, page, size);
    }

    public NotificationResponse markAsRead(UUID userId, UUID notificationId) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        return transactionService.markAsRead(userId, notificationId);
    }

    private static String buildTitle(NotificationType type) {
        return switch (type) {
            case ORDER_CONFIRMED -> "Order confirmed";
            case ORDER_CANCELLED -> "Order cancelled";
            case ORDER_EXPIRED -> "Order expired";
            case REFUND_COMPLETED -> "Refund completed";
        };
    }

    private static String buildMessage(
            NotificationType type,
            UUID orderId,
            long amountCents,
            String currency,
            String reason
    ) {
        String amountText = formatAmount(amountCents, currency);
        return switch (type) {
            case ORDER_CONFIRMED -> "Order " + orderId + " for " + amountText + " has been confirmed.";
            case ORDER_CANCELLED -> (reason != null && !reason.isBlank())
                    ? "Order " + orderId + " for " + amountText + " was cancelled (" + reason + ")."
                    : "Order " + orderId + " for " + amountText + " was cancelled.";
            case ORDER_EXPIRED -> "Order " + orderId + " for " + amountText + " expired before payment completed.";
            case REFUND_COMPLETED -> "Refund for order " + orderId + " (" + amountText + ") has been completed.";
        };
    }

    private static String formatAmount(long amountCents, String currency) {
        long whole = amountCents / 100;
        long cents = Math.abs(amountCents % 100);
        return whole + "." + (cents < 10 ? "0" + cents : String.valueOf(cents)) + " " + currency;
    }
}
