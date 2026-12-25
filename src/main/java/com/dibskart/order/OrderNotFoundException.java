package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class OrderNotFoundException extends DomainException {

    public OrderNotFoundException(UUID orderId) {
        super(HttpStatus.NOT_FOUND, "ORDER_NOT_FOUND", "Order not found: " + orderId);
    }
}
