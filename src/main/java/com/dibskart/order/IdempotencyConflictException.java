package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class IdempotencyConflictException extends DomainException {

    public IdempotencyConflictException(String idempotencyKey) {
        super(
                HttpStatus.UNPROCESSABLE_ENTITY,
                "IDEMPOTENCY_KEY_CONFLICT",
                "Idempotency-Key '" + idempotencyKey + "' was already used with a different request payload"
        );
    }
}
