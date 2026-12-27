package com.dibskart.flashsale;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class FlashSaleSoldOutException extends DomainException {

    public FlashSaleSoldOutException(UUID productId, UUID flashSaleId, int requestedQuantity) {
        super(
                HttpStatus.CONFLICT,
                "FLASH_SALE_SOLD_OUT",
                "Flash sale " + flashSaleId + " for product " + productId
                        + " does not have " + requestedQuantity + " units remaining"
        );
    }
}
