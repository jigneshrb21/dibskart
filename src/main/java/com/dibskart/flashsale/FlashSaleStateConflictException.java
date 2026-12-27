package com.dibskart.flashsale;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class FlashSaleStateConflictException extends DomainException {

    public FlashSaleStateConflictException(UUID productId) {
        super(
                HttpStatus.CONFLICT,
                "FLASH_SALE_CONFLICT",
                "Flash sale state changed concurrently for product " + productId + "; please retry"
        );
    }
}
