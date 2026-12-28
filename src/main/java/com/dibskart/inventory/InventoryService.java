package com.dibskart.inventory;

import com.dibskart.common.event.CatalogChangedEvent;
import com.dibskart.product.ProductLookupService;
import com.dibskart.product.ProductNotFoundException;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
public class InventoryService {

    public static final int MAX_STOCK_ADDITION = 1_000_000;

    private final InventoryRepository inventoryRepository;
    private final ProductLookupService productLookupService;
    private final ApplicationEventPublisher eventPublisher;

    InventoryService(
            InventoryRepository inventoryRepository,
            ProductLookupService productLookupService,
            ApplicationEventPublisher eventPublisher
    ) {
        this.inventoryRepository = inventoryRepository;
        this.productLookupService = productLookupService;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public StockResponse addStock(UUID productId, AddStockRequest request) {
        int quantity = request.quantity();
        if (quantity < 1 || quantity > MAX_STOCK_ADDITION) {
            throw new IllegalArgumentException("Stock addition quantity out of allowed bounds: " + quantity);
        }

        productLookupService.getRequiredProduct(productId);

        int rowsAffected = inventoryRepository.upsertAddStock(productId, quantity);
        if (rowsAffected != 1) {
            throw new StockOverflowException("Adding " + quantity + " units would exceed maximum inventory capacity");
        }

        InventoryEntity updated = inventoryRepository.findById(productId)
                .orElseThrow(() -> new IllegalStateException("Inventory row missing immediately after upsert"));

        eventPublisher.publishEvent(new CatalogChangedEvent(productId));

        return new StockResponse(
                updated.getProductId(),
                updated.getAvailableQuantity(),
                updated.getVersion(),
                updated.getUpdatedAt()
        );
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void deductStock(UUID productId, int quantity) {
        if (quantity < 1) {
            throw new IllegalArgumentException("Deduction quantity must be positive");
        }

        int updatedRows = inventoryRepository.deductStockIfAvailable(productId, quantity);
        if (updatedRows != 1) {
            if (!productLookupService.existsById(productId)) {
                throw new ProductNotFoundException(productId);
            }
            throw new InsufficientStockException(productId, quantity);
        }
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void releaseStock(UUID productId, int quantity) {
        if (quantity < 1) {
            throw new IllegalArgumentException("Release quantity must be positive");
        }

        int updatedRows = inventoryRepository.releaseStock(productId, quantity);
        if (updatedRows != 1) {
            throw new IllegalStateException("Inventory row missing while releasing stock for product " + productId);
        }
    }

    @Transactional(readOnly = true)
    public int getAvailableQuantity(UUID productId) {
        return inventoryRepository.findById(productId)
                .map(InventoryEntity::getAvailableQuantity)
                .orElse(0);
    }

    @Transactional(readOnly = true)
    public Set<UUID> findInStockProductIds(Collection<UUID> productIds) {
        if (productIds == null || productIds.isEmpty()) {
            return Set.of();
        }
        return Set.copyOf(inventoryRepository.findInStockProductIds(productIds));
    }

    @Transactional(readOnly = true)
    public boolean isInStock(UUID productId) {
        return !findInStockProductIds(List.of(productId)).isEmpty();
    }
}
