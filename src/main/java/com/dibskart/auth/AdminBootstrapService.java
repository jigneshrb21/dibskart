package com.dibskart.auth;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class AdminBootstrapService {

    private static final Logger log = LoggerFactory.getLogger(AdminBootstrapService.class);

    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final SecurityProperties securityProperties;

    AdminBootstrapService(
            UserRepository userRepository,
            PasswordEncoder passwordEncoder,
            SecurityProperties securityProperties
    ) {
        this.userRepository = userRepository;
        this.passwordEncoder = passwordEncoder;
        this.securityProperties = securityProperties;
    }

    @Transactional
    public void ensureBootstrapAdmin() {
        var config = securityProperties.bootstrapAdmin();
        if (config == null) {
            return;
        }
        ensureBootstrapAdmin(config.email(), config.password());
    }

    @Transactional
    public void ensureBootstrapAdmin(String rawEmail, String rawPassword) {
        boolean hasEmail = rawEmail != null && !rawEmail.isBlank();
        boolean hasPassword = rawPassword != null && !rawPassword.isBlank();
        if (hasEmail != hasPassword) {
            throw new IllegalStateException(
                    "Both BOOTSTRAP_ADMIN_EMAIL and BOOTSTRAP_ADMIN_PASSWORD must be provided together"
            );
        }
        if (!hasEmail) {
            log.info("BOOTSTRAP_ADMIN_EMAIL/PASSWORD not configured; skipping admin bootstrap");
            return;
        }

        String email = AuthService.normalizeEmail(rawEmail);
        AuthService.validatePasswordBounds(rawPassword);

        Optional<UserEntity> existing = userRepository.findByEmail(email);
        if (existing.isPresent()) {
            verifyAdminRole(email, existing.get());
            return;
        }

        String passwordHash = passwordEncoder.encode(rawPassword);
        Optional<UserEntity> inserted = userRepository.insertIfAbsent(
                UUID.randomUUID(),
                email,
                passwordHash,
                UserRole.ADMIN.name()
        );
        if (inserted.isEmpty()) {
            UserEntity concurrent = userRepository.findByEmail(email)
                    .orElseThrow(() -> new IllegalStateException("Bootstrap admin row missing after conflict: " + email));
            verifyAdminRole(email, concurrent);
        }
    }

    private void verifyAdminRole(String email, UserEntity user) {
        if (user.getRole() != UserRole.ADMIN) {
            throw new IllegalStateException(
                    "Bootstrap admin email '" + email + "' already belongs to a " + user.getRole()
                            + " user; refusing to skip or promote"
            );
        }
    }
}
