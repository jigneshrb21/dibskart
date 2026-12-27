package com.dibskart.cart;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

interface CartRepository extends JpaRepository<CartEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO carts (user_id, created_at, updated_at)
            VALUES (:userId, NOW(), NOW())
            ON CONFLICT (user_id) DO NOTHING
            """)
    int ensureExists(@Param("userId") UUID userId);

    @Query(nativeQuery = true, value = "SELECT * FROM carts WHERE user_id = :userId FOR UPDATE")
    Optional<CartEntity> lockByUserId(@Param("userId") UUID userId);

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = "UPDATE carts SET updated_at = NOW() WHERE user_id = :userId")
    int touchUpdatedAt(@Param("userId") UUID userId);
}
