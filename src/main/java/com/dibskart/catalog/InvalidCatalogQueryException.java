package com.dibskart.catalog;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidCatalogQueryException extends DomainException {

    public InvalidCatalogQueryException(String message) {
        super(HttpStatus.BAD_REQUEST, "INVALID_QUERY_PARAMETER", message);
    }
}
