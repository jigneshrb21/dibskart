package com.dibskart.flashsale;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

interface FlashSaleRepository extends JpaRepository<FlashSaleEntity, UUID> {

    @Query(nativeQuery = true, value = """
            INSERT INTO flash_sales (
                id, product_id, sale_price_cents, currency,
                starts_at, ends_at, sale_quantity, reserved_quantity, per_user_limit,
                created_at, updated_at
            )
            SELECT
                :id, :productId, :salePriceCents, :currency,
                :startsAt, :endsAt, :saleQuantity, 0, :perUserLimit,
                NOW(), NOW()
            WHERE CAST(:endsAt AS TIMESTAMPTZ) > NOW()
            RETURNING *
            """)
    Optional<FlashSaleEntity> insertIfNotEnded(
            @Param("id") UUID id,
            @Param("productId") UUID productId,
            @Param("salePriceCents") long salePriceCents,
            @Param("currency") String currency,
            @Param("startsAt") Instant startsAt,
            @Param("endsAt") Instant endsAt,
            @Param("saleQuantity") int saleQuantity,
            @Param("perUserLimit") int perUserLimit
    );

    @Query(nativeQuery = true, value = """
            SELECT *
            FROM flash_sales
            WHERE product_id IN (:productIds)
              AND starts_at <= NOW()
              AND ends_at > NOW()
            ORDER BY product_id::text ASC
            """)
    List<FlashSaleEntity> findActiveSalesForProducts(@Param("productIds") Collection<UUID> productIds);

    @Query(nativeQuery = true, value = """
            UPDATE flash_sales
            SET reserved_quantity = reserved_quantity + :quantity,
                updated_at = NOW()
            WHERE id = :saleId
              AND starts_at <= NOW()
              AND ends_at > NOW()
              AND reserved_quantity + :quantity <= sale_quantity
            RETURNING *
            """)
    Optional<FlashSaleEntity> reserveSaleStockIfAvailable(
            @Param("saleId") UUID saleId,
            @Param("quantity") int quantity
    );

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE flash_sales
            SET reserved_quantity = reserved_quantity - :quantity,
                updated_at = NOW()
            WHERE id = :saleId
              AND reserved_quantity >= :quantity
            """)
    int releaseSaleStock(
            @Param("saleId") UUID saleId,
            @Param("quantity") int quantity
    );

    @Query(nativeQuery = true, value = """
            SELECT COUNT(*)
            FROM flash_sales
            WHERE ends_at > NOW()
            """)
    long countActiveAndUpcoming();

    @Query(nativeQuery = true, value = """
            SELECT *
            FROM flash_sales
            WHERE ends_at > NOW()
            ORDER BY starts_at ASC, id ASC
            LIMIT :limit OFFSET :offset
            """)
    List<FlashSaleEntity> findActiveAndUpcomingPage(
            @Param("limit") int limit,
            @Param("offset") int offset
    );

    @Query(nativeQuery = true, value = """
            SELECT id
            FROM flash_sales
            WHERE id IN (:saleIds)
              AND starts_at <= NOW()
              AND ends_at > NOW()
            """)
    List<UUID> findActiveSaleIdsIn(@Param("saleIds") Collection<UUID> saleIds);
}
