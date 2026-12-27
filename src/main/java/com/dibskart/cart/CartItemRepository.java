package com.dibskart.cart;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

interface CartItemRepository extends JpaRepository<CartItemEntity, UUID> {

    List<CartItemEntity> findByUserIdOrderByProductIdAsc(UUID userId);

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO cart_items (id, user_id, product_id, quantity, created_at, updated_at)
            VALUES (:id, :userId, :productId, :quantity, NOW(), NOW())
            ON CONFLICT (user_id, product_id) DO UPDATE
            SET quantity = EXCLUDED.quantity,
                updated_at = NOW()
            """)
    int upsertItem(
            @Param("id") UUID id,
            @Param("userId") UUID userId,
            @Param("productId") UUID productId,
            @Param("quantity") int quantity
    );

    @Modifying(flushAutomatically = true)
    int deleteByUserIdAndProductId(UUID userId, UUID productId);

    @Modifying(flushAutomatically = true)
    int deleteAllByUserId(UUID userId);
}
