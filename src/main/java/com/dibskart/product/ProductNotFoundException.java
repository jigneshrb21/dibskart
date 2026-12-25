package com.dibskart.product;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class ProductNotFoundException extends DomainException {

    public ProductNotFoundException(UUID productId) {
        super(HttpStatus.NOT_FOUND, "PRODUCT_NOT_FOUND", "Product not found: " + productId);
    }
}
