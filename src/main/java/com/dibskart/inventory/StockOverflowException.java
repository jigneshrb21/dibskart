package com.dibskart.inventory;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class StockOverflowException extends DomainException {

    public StockOverflowException(String message) {
        super(HttpStatus.BAD_REQUEST, "STOCK_OVERFLOW", message);
    }
}
