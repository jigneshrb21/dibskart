package com.dibskart.catalog;

import com.dibskart.inventory.InventoryService;
import com.dibskart.product.ProductService;
import com.dibskart.product.ProductSnapshot;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
class CatalogDbReader {

    private final ProductService productService;
    private final InventoryService inventoryService;

    CatalogDbReader(ProductService productService, InventoryService inventoryService) {
        this.productService = productService;
        this.inventoryService = inventoryService;
    }

    @Transactional(readOnly = true)
    ProductPageResponse browseProducts(
            String nameLikePattern,
            Long minPrice,
            Long maxPrice,
            int page,
            int size,
            Sort sort
    ) {
        ProductService.ProductSearchPage searchPage = productService.searchProducts(
                nameLikePattern,
                minPrice,
                maxPrice,
                page,
                size,
                sort
        );

        List<UUID> productIds = searchPage.items().stream().map(ProductSnapshot::id).toList();
        Set<UUID> inStockIds = inventoryService.findInStockProductIds(productIds);

        List<CatalogProductResponse> items = searchPage.items().stream()
                .map(product -> toResponse(product, inStockIds.contains(product.id())))
                .toList();

        return new ProductPageResponse(
                items,
                searchPage.page(),
                searchPage.size(),
                searchPage.totalElements(),
                searchPage.totalPages(),
                searchPage.hasNext(),
                searchPage.hasPrevious()
        );
    }

    @Transactional(readOnly = true)
    CatalogProductResponse getProduct(UUID productId) {
        ProductSnapshot product = productService.getRequiredProduct(productId);
        boolean inStock = inventoryService.isInStock(productId);
        return toResponse(product, inStock);
    }

    private CatalogProductResponse toResponse(ProductSnapshot product, boolean inStock) {
        return new CatalogProductResponse(
                product.id(),
                product.sku(),
                product.name(),
                product.description(),
                product.priceCents(),
                product.currency(),
                inStock,
                product.createdAt(),
                product.updatedAt()
        );
    }
}
