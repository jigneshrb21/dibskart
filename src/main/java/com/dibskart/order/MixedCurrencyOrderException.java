package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class MixedCurrencyOrderException extends DomainException {

    public MixedCurrencyOrderException(String expectedCurrency, String actualCurrency) {
        super(
                HttpStatus.BAD_REQUEST,
                "MIXED_CURRENCY_ORDER",
                "All items in a cart or order must share the same currency (expected "
                        + expectedCurrency + ", got " + actualCurrency + ")"
        );
    }
}
