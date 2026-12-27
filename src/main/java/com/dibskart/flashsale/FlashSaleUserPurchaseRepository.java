package com.dibskart.flashsale;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

interface FlashSaleUserPurchaseRepository extends JpaRepository<FlashSaleUserPurchaseEntity, FlashSaleUserPurchaseId> {

    @Query(nativeQuery = true, value = """
            INSERT INTO flash_sale_user_purchases (
                flash_sale_id, user_id, reserved_quantity, created_at, updated_at
            )
            SELECT :saleId, :userId, :quantity, NOW(), NOW()
            WHERE :quantity > 0 AND :quantity <= :perUserLimit
            ON CONFLICT (flash_sale_id, user_id) DO UPDATE
            SET reserved_quantity = flash_sale_user_purchases.reserved_quantity + EXCLUDED.reserved_quantity,
                updated_at = NOW()
            WHERE flash_sale_user_purchases.reserved_quantity + EXCLUDED.reserved_quantity <= :perUserLimit
            RETURNING *
            """)
    Optional<FlashSaleUserPurchaseEntity> reserveUserAllowanceIfWithinLimit(
            @Param("saleId") UUID saleId,
            @Param("userId") UUID userId,
            @Param("quantity") int quantity,
            @Param("perUserLimit") int perUserLimit
    );

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE flash_sale_user_purchases
            SET reserved_quantity = reserved_quantity - :quantity,
                updated_at = NOW()
            WHERE flash_sale_id = :saleId
              AND user_id = :userId
              AND reserved_quantity >= :quantity
            """)
    int releaseUserAllowance(
            @Param("saleId") UUID saleId,
            @Param("userId") UUID userId,
            @Param("quantity") int quantity
    );
}
