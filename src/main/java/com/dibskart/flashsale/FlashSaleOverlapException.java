package com.dibskart.flashsale;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class FlashSaleOverlapException extends DomainException {

    public FlashSaleOverlapException(UUID productId) {
        super(
                HttpStatus.CONFLICT,
                "FLASH_SALE_OVERLAP",
                "Flash sale window overlaps an existing sale for product " + productId
        );
    }
}
