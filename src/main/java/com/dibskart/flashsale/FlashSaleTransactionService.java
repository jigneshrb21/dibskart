package com.dibskart.flashsale;

import com.dibskart.product.ProductLookupService;
import com.dibskart.product.ProductSnapshot;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Service
class FlashSaleTransactionService {

    private final FlashSaleRepository flashSaleRepository;
    private final FlashSaleUserPurchaseRepository userPurchaseRepository;
    private final ProductLookupService productLookupService;

    FlashSaleTransactionService(
            FlashSaleRepository flashSaleRepository,
            FlashSaleUserPurchaseRepository userPurchaseRepository,
            ProductLookupService productLookupService
    ) {
        this.flashSaleRepository = flashSaleRepository;
        this.userPurchaseRepository = userPurchaseRepository;
        this.productLookupService = productLookupService;
    }

    @Transactional
    FlashSaleResponse createFlashSaleInTx(CreateFlashSaleRequest request) {
        ProductSnapshot product = productLookupService.getRequiredProduct(request.productId());
        if (request.salePriceCents() >= product.priceCents()) {
            throw new InvalidFlashSaleRequestException(
                    "salePriceCents (" + request.salePriceCents()
                            + ") must be below regular product price (" + product.priceCents() + ")"
            );
        }

        FlashSaleEntity saved = flashSaleRepository.insertIfNotEnded(
                UUID.randomUUID(),
                product.id(),
                request.salePriceCents(),
                product.currency(),
                request.startsAt(),
                request.endsAt(),
                request.saleQuantity(),
                request.perUserLimit()
        ).orElseThrow(() -> new InvalidFlashSaleRequestException("Flash sale endsAt must be in the future"));

        boolean active = !flashSaleRepository.findActiveSaleIdsIn(List.of(saved.getId())).isEmpty();
        return toResponse(saved, active ? FlashSaleStatus.ACTIVE : FlashSaleStatus.UPCOMING);
    }

    @Transactional(readOnly = true)
    FlashSalePageResponse listActiveAndUpcomingInTx(int page, int size) {
        long totalElements = flashSaleRepository.countActiveAndUpcoming();
        int offset = page * size;
        List<FlashSaleEntity> entities = totalElements > offset
                ? flashSaleRepository.findActiveAndUpcomingPage(size, offset)
                : List.of();

        Set<UUID> activeIds = entities.isEmpty()
                ? Set.of()
                : Set.copyOf(flashSaleRepository.findActiveSaleIdsIn(
                        entities.stream().map(FlashSaleEntity::getId).toList()
                ));

        List<FlashSaleResponse> items = entities.stream()
                .map(entity -> toResponse(
                        entity,
                        activeIds.contains(entity.getId()) ? FlashSaleStatus.ACTIVE : FlashSaleStatus.UPCOMING
                ))
                .toList();

        int totalPages = totalElements == 0 ? 0 : (int) Math.ceil((double) totalElements / size);
        return new FlashSalePageResponse(
                items,
                page,
                size,
                totalElements,
                totalPages,
                page + 1 < totalPages,
                page > 0
        );
    }

    @Transactional(readOnly = true)
    Map<UUID, FlashSaleService.ActiveFlashSale> findActiveSalesByProductId(Collection<UUID> productIds) {
        if (productIds == null || productIds.isEmpty()) {
            return Map.of();
        }
        List<FlashSaleEntity> active = flashSaleRepository.findActiveSalesForProducts(productIds);
        Map<UUID, FlashSaleService.ActiveFlashSale> byProductId = new LinkedHashMap<>(active.size());
        for (FlashSaleEntity entity : active) {
            byProductId.put(entity.getProductId(), new FlashSaleService.ActiveFlashSale(
                    entity.getId(),
                    entity.getProductId(),
                    entity.getSalePriceCents(),
                    entity.getCurrency(),
                    entity.getSaleQuantity(),
                    entity.getReservedQuantity(),
                    entity.getPerUserLimit(),
                    entity.getStartsAt(),
                    entity.getEndsAt()
            ));
        }
        return Map.copyOf(byProductId);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    void reserveSaleStockInCurrentTx(UUID productId, UUID flashSaleId, int quantity) {
        if (quantity < 1) {
            throw new IllegalArgumentException("Flash sale reserve quantity must be positive");
        }
        flashSaleRepository.reserveSaleStockIfAvailable(flashSaleId, quantity)
                .orElseThrow(() -> new FlashSaleSoldOutException(productId, flashSaleId, quantity));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    void reserveUserAllowanceInCurrentTx(
            UUID flashSaleId,
            UUID productId,
            UUID userId,
            int quantity,
            int perUserLimit
    ) {
        if (quantity < 1) {
            throw new IllegalArgumentException("Flash sale user reserve quantity must be positive");
        }
        userPurchaseRepository.reserveUserAllowanceIfWithinLimit(flashSaleId, userId, quantity, perUserLimit)
                .orElseThrow(() -> new FlashSaleUserLimitExceededException(flashSaleId, productId, perUserLimit));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    void releaseSaleStockInCurrentTx(UUID flashSaleId, int quantity) {
        if (quantity < 1) {
            throw new IllegalArgumentException("Flash sale release quantity must be positive");
        }
        int updated = flashSaleRepository.releaseSaleStock(flashSaleId, quantity);
        if (updated != 1) {
            throw new IllegalStateException(
                    "Flash sale release updated " + updated + " row(s) instead of 1 for sale "
                            + flashSaleId + " (quantity=" + quantity + ")"
            );
        }
    }

    @Transactional(propagation = Propagation.MANDATORY)
    void releaseUserAllowanceInCurrentTx(UUID flashSaleId, UUID userId, int quantity) {
        if (quantity < 1) {
            throw new IllegalArgumentException("Flash sale user release quantity must be positive");
        }
        int updated = userPurchaseRepository.releaseUserAllowance(flashSaleId, userId, quantity);
        if (updated != 1) {
            throw new IllegalStateException(
                    "Flash sale user allowance release updated " + updated + " row(s) instead of 1 for sale "
                            + flashSaleId + ", user " + userId + " (quantity=" + quantity + ")"
            );
        }
    }

    private FlashSaleResponse toResponse(FlashSaleEntity entity, FlashSaleStatus status) {
        int remaining = Math.max(0, entity.getSaleQuantity() - entity.getReservedQuantity());
        return new FlashSaleResponse(
                entity.getId(),
                entity.getProductId(),
                entity.getSalePriceCents(),
                entity.getCurrency(),
                entity.getStartsAt(),
                entity.getEndsAt(),
                entity.getSaleQuantity(),
                entity.getReservedQuantity(),
                remaining,
                entity.getPerUserLimit(),
                status,
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
