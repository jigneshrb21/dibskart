package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidIdempotencyKeyException extends DomainException {

    public InvalidIdempotencyKeyException(String message) {
        super(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY", message);
    }
}
