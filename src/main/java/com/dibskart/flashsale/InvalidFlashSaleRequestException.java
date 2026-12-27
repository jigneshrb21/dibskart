package com.dibskart.flashsale;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidFlashSaleRequestException extends DomainException {

    public InvalidFlashSaleRequestException(String message) {
        super(HttpStatus.BAD_REQUEST, "INVALID_FLASH_SALE", message);
    }
}
