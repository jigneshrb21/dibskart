package com.dibskart.cart;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class CartLimitExceededException extends DomainException {

    public CartLimitExceededException(String message) {
        super(HttpStatus.BAD_REQUEST, "CART_LIMIT_EXCEEDED", message);
    }
}
