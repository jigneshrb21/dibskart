package com.dibskart.product;

import com.dibskart.common.error.ConstraintViolations;
import com.dibskart.common.event.CatalogChangedEvent;
import jakarta.persistence.criteria.Predicate;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
public class ProductService implements ProductLookupService {

    private static final String SKU_UNIQUE_CONSTRAINT_NAME = "products_sku_key";

    private final ProductRepository productRepository;
    private final ApplicationEventPublisher eventPublisher;

    ProductService(ProductRepository productRepository, ApplicationEventPublisher eventPublisher) {
        this.productRepository = productRepository;
        this.eventPublisher = eventPublisher;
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
            eventPublisher.publishEvent(new CatalogChangedEvent(saved.getId()));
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

    @Transactional(readOnly = true)
    public ProductSearchPage searchProducts(
            String nameLikePattern,
            Long minPriceCents,
            Long maxPriceCents,
            int page,
            int size,
            Sort sort
    ) {
        Specification<ProductEntity> spec = (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (nameLikePattern != null) {
                predicates.add(cb.like(cb.lower(root.get("name")), nameLikePattern, '\\'));
            }
            if (minPriceCents != null) {
                predicates.add(cb.greaterThanOrEqualTo(root.get("priceCents"), minPriceCents));
            }
            if (maxPriceCents != null) {
                predicates.add(cb.lessThanOrEqualTo(root.get("priceCents"), maxPriceCents));
            }
            return cb.and(predicates.toArray(Predicate[]::new));
        };

        Page<ProductEntity> result = productRepository.findAll(spec, PageRequest.of(page, size, sort));
        List<ProductSnapshot> items = result.getContent().stream()
                .map(this::toSnapshot)
                .toList();
        return new ProductSearchPage(
                items,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.hasNext(),
                result.hasPrevious()
        );
    }

    public record ProductSearchPage(
            List<ProductSnapshot> items,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean hasNext,
            boolean hasPrevious
    ) {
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
