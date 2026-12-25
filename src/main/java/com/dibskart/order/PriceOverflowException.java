package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class PriceOverflowException extends DomainException {

    public PriceOverflowException(String message) {
        super(HttpStatus.BAD_REQUEST, "PRICE_OVERFLOW", message);
    }
}
