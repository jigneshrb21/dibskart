package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidOrderQueryException extends DomainException {

    public InvalidOrderQueryException(String message) {
        super(HttpStatus.BAD_REQUEST, "INVALID_QUERY_PARAMETER", message);
    }
}
