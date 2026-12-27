package com.dibskart.auth;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class EmailAlreadyExistsException extends DomainException {

    public EmailAlreadyExistsException(String email) {
        super(
                HttpStatus.CONFLICT,
                "EMAIL_ALREADY_EXISTS",
                "An account with email '" + email + "' already exists"
        );
    }
}
