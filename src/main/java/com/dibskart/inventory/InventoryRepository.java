package com.dibskart.inventory;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

interface InventoryRepository extends JpaRepository<InventoryEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO inventory (product_id, available_quantity, version, created_at, updated_at)
            VALUES (:productId, :quantity, 0, NOW(), NOW())
            ON CONFLICT (product_id) DO UPDATE
            SET available_quantity = inventory.available_quantity + EXCLUDED.available_quantity,
                version = inventory.version + 1,
                updated_at = NOW()
            WHERE inventory.available_quantity <= 2147483647 - EXCLUDED.available_quantity
            """)
    int upsertAddStock(@Param("productId") UUID productId, @Param("quantity") int quantity);

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE inventory
            SET available_quantity = available_quantity - :quantity,
                version = version + 1,
                updated_at = NOW()
            WHERE product_id = :productId
              AND available_quantity >= :quantity
            """)
    int deductStockIfAvailable(@Param("productId") UUID productId, @Param("quantity") int quantity);

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE inventory
            SET available_quantity = available_quantity + :quantity,
                version = version + 1,
                updated_at = NOW()
            WHERE product_id = :productId
            """)
    int releaseStock(@Param("productId") UUID productId, @Param("quantity") int quantity);

    @Query(nativeQuery = true, value = """
            SELECT product_id
            FROM inventory
            WHERE product_id IN (:productIds)
              AND available_quantity > 0
            """)
    List<UUID> findInStockProductIds(@Param("productIds") Collection<UUID> productIds);
}
