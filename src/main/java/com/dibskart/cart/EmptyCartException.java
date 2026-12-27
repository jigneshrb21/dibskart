package com.dibskart.cart;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class EmptyCartException extends DomainException {

    public EmptyCartException(UUID userId) {
        super(HttpStatus.CONFLICT, "EMPTY_CART", "Cart is empty for user " + userId);
    }
}
