package com.dibskart.auth;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record RegisterRequest(
        @NotBlank(message = "email is required")
        @Email(message = "email must be valid")
        @Size(max = 255, message = "email must not exceed 255 characters")
        String email,

        @NotBlank(message = "password is required")
        @Size(min = AuthService.MIN_PASSWORD_LENGTH,
                message = "password must be at least " + AuthService.MIN_PASSWORD_LENGTH + " characters")
        @Utf8MaxBytes(value = AuthService.MAX_PASSWORD_BYTES,
                message = "password must not exceed " + AuthService.MAX_PASSWORD_BYTES + " bytes")
        String password
) {
}
