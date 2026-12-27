package com.dibskart.flashsale;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class FlashSaleUserLimitExceededException extends DomainException {

    public FlashSaleUserLimitExceededException(UUID flashSaleId, UUID productId, int perUserLimit) {
        super(
                HttpStatus.CONFLICT,
                "FLASH_SALE_USER_LIMIT_EXCEEDED",
                "Per-user limit of " + perUserLimit + " exceeded for flash sale " + flashSaleId
                        + " on product " + productId
        );
    }
}
