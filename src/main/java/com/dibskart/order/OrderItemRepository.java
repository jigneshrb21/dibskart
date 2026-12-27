package com.dibskart.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

interface OrderItemRepository extends JpaRepository<OrderItemEntity, UUID> {

    List<OrderItemEntity> findByOrderIdOrderByProductIdAsc(UUID orderId);

    List<OrderItemEntity> findByOrderIdInOrderByOrderIdAscProductIdAsc(Collection<UUID> orderIds);

    @Query(nativeQuery = true, value = """
            INSERT INTO order_items (
                id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, flash_sale_id, created_at
            ) VALUES (
                :id, :orderId, :productId, :quantity, :unitPriceCents, :lineTotalCents, :currency, CAST(:flashSaleId AS UUID), NOW()
            )
            RETURNING *
            """)
    OrderItemEntity insertOrderItem(
            @Param("id") UUID id,
            @Param("orderId") UUID orderId,
            @Param("productId") UUID productId,
            @Param("quantity") int quantity,
            @Param("unitPriceCents") long unitPriceCents,
            @Param("lineTotalCents") long lineTotalCents,
            @Param("currency") String currency,
            @Param("flashSaleId") UUID flashSaleId
    );
}
