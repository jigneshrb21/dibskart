package com.dibskart.notification;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidNotificationQueryException extends DomainException {

    public InvalidNotificationQueryException(String message) {
        super(HttpStatus.BAD_REQUEST, "INVALID_NOTIFICATION_QUERY", message);
    }
}
