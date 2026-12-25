package com.dibskart.product;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class DuplicateProductSkuException extends DomainException {

    public DuplicateProductSkuException(String sku) {
        super(HttpStatus.CONFLICT, "DUPLICATE_SKU", "Product with SKU '" + sku + "' already exists");
    }
}
