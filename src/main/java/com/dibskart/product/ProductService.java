package com.dibskart.product;

import com.dibskart.common.error.ConstraintViolations;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Locale;
import java.util.UUID;

@Service
public class ProductService implements ProductLookupService {

    private static final String SKU_UNIQUE_CONSTRAINT_NAME = "products_sku_key";

    private final ProductRepository productRepository;

    ProductService(ProductRepository productRepository) {
        this.productRepository = productRepository;
    }

    @Transactional
    public ProductResponse createProduct(CreateProductRequest request) {
        String normalizedSku = request.sku().trim();
        if (productRepository.existsBySku(normalizedSku)) {
            throw new DuplicateProductSkuException(normalizedSku);
        }

        ProductEntity entity = new ProductEntity(
                UUID.randomUUID(),
                normalizedSku,
                request.name().trim(),
                request.description() == null ? null : request.description().trim(),
                request.priceCents(),
                request.currency().trim().toUpperCase(Locale.ROOT)
        );

        try {
            ProductEntity saved = productRepository.saveAndFlush(entity);
            return toResponse(saved);
        } catch (DataIntegrityViolationException ex) {
            if (ConstraintViolations.hasConstraint(ex, SKU_UNIQUE_CONSTRAINT_NAME)) {
                throw new DuplicateProductSkuException(normalizedSku);
            }
            throw ex;
        }
    }

    @Override
    @Transactional(readOnly = true)
    public ProductSnapshot getRequiredProduct(UUID productId) {
        return productRepository.findById(productId)
                .map(this::toSnapshot)
                .orElseThrow(() -> new ProductNotFoundException(productId));
    }

    @Override
    @Transactional(readOnly = true)
    public boolean existsById(UUID productId) {
        return productRepository.existsById(productId);
    }

    private ProductResponse toResponse(ProductEntity entity) {
        return new ProductResponse(
                entity.getId(),
                entity.getSku(),
                entity.getName(),
                entity.getDescription(),
                entity.getPriceCents(),
                entity.getCurrency(),
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }

    private ProductSnapshot toSnapshot(ProductEntity entity) {
        return new ProductSnapshot(
                entity.getId(),
                entity.getSku(),
                entity.getName(),
                entity.getDescription(),
                entity.getPriceCents(),
                entity.getCurrency(),
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
