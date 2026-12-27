package com.dibskart.cart;

import com.dibskart.flashsale.FlashSaleService;
import com.dibskart.inventory.InventoryService;
import com.dibskart.order.MixedCurrencyOrderException;
import com.dibskart.order.OrderPlacementResult;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderService;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.order.PriceOverflowException;
import com.dibskart.product.ProductLookupService;
import com.dibskart.product.ProductSnapshot;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Service
class CartTransactionService {

    private final CartRepository cartRepository;
    private final CartItemRepository cartItemRepository;
    private final ProductLookupService productLookupService;
    private final InventoryService inventoryService;
    private final FlashSaleService flashSaleService;
    private final OrderService orderService;

    CartTransactionService(
            CartRepository cartRepository,
            CartItemRepository cartItemRepository,
            ProductLookupService productLookupService,
            InventoryService inventoryService,
            FlashSaleService flashSaleService,
            OrderService orderService
    ) {
        this.cartRepository = cartRepository;
        this.cartItemRepository = cartItemRepository;
        this.productLookupService = productLookupService;
        this.inventoryService = inventoryService;
        this.flashSaleService = flashSaleService;
        this.orderService = orderService;
    }

    @Transactional(readOnly = true)
    CartResponse getCart(UUID userId) {
        return buildCartResponse(userId);
    }

    @Transactional
    CartResponse setItemQuantity(UUID userId, UUID productId, int quantity) {
        if (quantity < 1 || quantity > OrderService.MAX_ORDER_QUANTITY) {
            throw new CartLimitExceededException("Item quantity out of allowed bounds: " + quantity);
        }

        lockCartRow(userId);

        ProductSnapshot target = productLookupService.getRequiredProduct(productId);
        List<CartItemEntity> existing = cartItemRepository.findByUserIdOrderByProductIdAsc(userId);

        boolean alreadyInCart = false;
        for (CartItemEntity item : existing) {
            if (item.getProductId().equals(productId)) {
                alreadyInCart = true;
            } else {
                ProductSnapshot other = productLookupService.getRequiredProduct(item.getProductId());
                if (!other.currency().equals(target.currency())) {
                    throw new MixedCurrencyOrderException(other.currency(), target.currency());
                }
            }
        }

        if (!alreadyInCart && existing.size() >= OrderService.MAX_DISTINCT_ITEMS_PER_ORDER) {
            throw new CartLimitExceededException(
                    "Cart cannot contain more than " + OrderService.MAX_DISTINCT_ITEMS_PER_ORDER + " distinct items"
            );
        }

        cartItemRepository.upsertItem(UUID.randomUUID(), userId, productId, quantity);
        cartRepository.touchUpdatedAt(userId);
        return buildCartResponse(userId);
    }

    @Transactional
    CartResponse removeItem(UUID userId, UUID productId) {
        lockCartRow(userId);
        cartItemRepository.deleteByUserIdAndProductId(userId, productId);
        cartRepository.touchUpdatedAt(userId);
        return buildCartResponse(userId);
    }

    @Transactional
    void clearCart(UUID userId) {
        lockCartRow(userId);
        cartItemRepository.deleteAllByUserId(userId);
        cartRepository.touchUpdatedAt(userId);
    }

    @Transactional
    OrderPlacementResult checkoutInTransaction(
            UUID userId,
            String normalizedIdempotencyKey,
            String checkoutHash
    ) {
        // Lock the user's cart row first so mutations and concurrent checkouts serialize cleanly.
        lockCartRow(userId);

        Optional<OrderResponse> replay = orderService.findReplayOrderInCurrentTx(
                userId,
                normalizedIdempotencyKey,
                checkoutHash
        );
        if (replay.isPresent()) {
            return new OrderPlacementResult(replay.get(), false);
        }

        List<CartItemEntity> cartItems = cartItemRepository.findByUserIdOrderByProductIdAsc(userId);
        if (cartItems.isEmpty()) {
            throw new EmptyCartException(userId);
        }

        List<PlaceOrderRequest.OrderItemRequest> orderItems = cartItems.stream()
                .sorted(Comparator.comparing(item -> item.getProductId().toString()))
                .map(item -> new PlaceOrderRequest.OrderItemRequest(item.getProductId(), item.getQuantity()))
                .toList();

        OrderResponse created = orderService.createOrderInCurrentTransaction(
                userId,
                normalizedIdempotencyKey,
                checkoutHash,
                orderItems
        );

        cartItemRepository.deleteAllByUserId(userId);
        cartRepository.touchUpdatedAt(userId);
        return new OrderPlacementResult(created, true);
    }

    private void lockCartRow(UUID userId) {
        cartRepository.ensureExists(userId);
        cartRepository.lockByUserId(userId)
                .orElseThrow(() -> new IllegalStateException("Cart row missing after ensureExists for user " + userId));
    }

    private CartResponse buildCartResponse(UUID userId) {
        List<CartItemEntity> entities = cartItemRepository.findByUserIdOrderByProductIdAsc(userId).stream()
                .sorted(Comparator.comparing(item -> item.getProductId().toString()))
                .toList();

        if (entities.isEmpty()) {
            return new CartResponse(userId, List.of(), 0, 0, null, 0L);
        }

        List<UUID> productIds = entities.stream().map(CartItemEntity::getProductId).toList();
        Set<UUID> inStockIds = inventoryService.findInStockProductIds(productIds);
        Map<UUID, FlashSaleService.ActiveFlashSale> activeSales = flashSaleService.findActiveSalesByProductId(productIds);

        List<CartResponse.CartItemResponse> items = new ArrayList<>(entities.size());
        String currency = null;
        long estimatedTotal = 0L;
        int totalQuantity = 0;

        for (CartItemEntity entity : entities) {
            ProductSnapshot product = productLookupService.getRequiredProduct(entity.getProductId());
            if (currency == null) {
                currency = product.currency();
            }
            FlashSaleService.ActiveFlashSale activeSale = activeSales.get(product.id());
            long effectiveUnitPriceCents = activeSale != null ? activeSale.salePriceCents() : product.priceCents();
            long lineTotal;
            try {
                lineTotal = Math.multiplyExact(effectiveUnitPriceCents, (long) entity.getQuantity());
                estimatedTotal = Math.addExact(estimatedTotal, lineTotal);
                totalQuantity = Math.addExact(totalQuantity, entity.getQuantity());
            } catch (ArithmeticException ex) {
                throw new PriceOverflowException("Cart total price or quantity exceeds supported range");
            }
            items.add(new CartResponse.CartItemResponse(
                    product.id(),
                    product.sku(),
                    product.name(),
                    entity.getQuantity(),
                    effectiveUnitPriceCents,
                    lineTotal,
                    product.currency(),
                    inStockIds.contains(product.id())
            ));
        }

        return new CartResponse(
                userId,
                items,
                items.size(),
                totalQuantity,
                currency,
                estimatedTotal
        );
    }
}
