package com.dibskart.auth;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.security")
public record SecurityProperties(
        Jwt jwt,
        BootstrapAdmin bootstrapAdmin
) {
    public record Jwt(
            String secret,
            String issuer,
            long expirationSeconds
    ) {
    }

    public record BootstrapAdmin(
            String email,
            String password
    ) {
    }
}
