package com.dibskart.notification;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class NotificationNotFoundException extends DomainException {

    public NotificationNotFoundException(UUID notificationId) {
        super(HttpStatus.NOT_FOUND, "NOTIFICATION_NOT_FOUND", "Notification not found: " + notificationId);
    }
}
