package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidOrderRequestException extends DomainException {

    public InvalidOrderRequestException(String message) {
        super(HttpStatus.BAD_REQUEST, "INVALID_ORDER_REQUEST", message);
    }
}
