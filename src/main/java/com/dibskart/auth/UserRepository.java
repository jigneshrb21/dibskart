package com.dibskart.auth;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

interface UserRepository extends JpaRepository<UserEntity, UUID> {

    Optional<UserEntity> findByEmail(String email);

    @Query(nativeQuery = true, value = """
            INSERT INTO users (id, email, password_hash, role, created_at, updated_at)
            VALUES (:id, :email, :passwordHash, :role, NOW(), NOW())
            ON CONFLICT (email) DO NOTHING
            RETURNING *
            """)
    Optional<UserEntity> insertIfAbsent(
            @Param("id") UUID id,
            @Param("email") String email,
            @Param("passwordHash") String passwordHash,
            @Param("role") String role
    );
}
