package com.dibskart.inventory;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class InsufficientStockException extends DomainException {

    public InsufficientStockException(UUID productId, int requestedQuantity) {
        super(
                HttpStatus.CONFLICT,
                "INSUFFICIENT_STOCK",
                "Insufficient stock for product " + productId + " (requested: " + requestedQuantity + ")"
        );
    }
}
