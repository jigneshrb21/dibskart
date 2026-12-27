package com.dibskart.flashsale;

import com.dibskart.common.error.ConstraintViolations;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;

@Service
public class FlashSaleService {

    public static final int DEFAULT_PAGE_SIZE = 20;
    public static final int MAX_PAGE_SIZE = 100;
    public static final int MAX_PAGE_OFFSET = 10_000;
    public static final String OVERLAP_CONSTRAINT_NAME = "excl_flash_sales_no_overlap";

    private final FlashSaleTransactionService transactionService;

    FlashSaleService(FlashSaleTransactionService transactionService) {
        this.transactionService = transactionService;
    }

    public FlashSaleResponse createFlashSale(CreateFlashSaleRequest request) {
        if (request == null || request.productId() == null) {
            throw new InvalidFlashSaleRequestException("Flash sale request and productId are required");
        }
        if (request.salePriceCents() == null || request.salePriceCents() < 1) {
            throw new InvalidFlashSaleRequestException("salePriceCents must be at least 1");
        }
        if (request.startsAt() == null || request.endsAt() == null || !request.endsAt().isAfter(request.startsAt())) {
            throw new InvalidFlashSaleRequestException("endsAt must be strictly after startsAt");
        }
        if (request.saleQuantity() == null || request.saleQuantity() < 1) {
            throw new InvalidFlashSaleRequestException("saleQuantity must be at least 1");
        }
        if (request.perUserLimit() == null || request.perUserLimit() < 1) {
            throw new InvalidFlashSaleRequestException("perUserLimit must be at least 1");
        }

        try {
            return transactionService.createFlashSaleInTx(request);
        } catch (DataIntegrityViolationException ex) {
            if (ConstraintViolations.hasConstraint(ex, OVERLAP_CONSTRAINT_NAME)) {
                throw new FlashSaleOverlapException(request.productId());
            }
            throw ex;
        }
    }

    public FlashSalePageResponse listActiveAndUpcomingSales(int page, int size) {
        if (page < 0) {
            throw new InvalidFlashSaleRequestException("page must be >= 0");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new InvalidFlashSaleRequestException("size must be between 1 and " + MAX_PAGE_SIZE);
        }
        long offset = (long) page * (long) size;
        if (offset > MAX_PAGE_OFFSET) {
            throw new InvalidFlashSaleRequestException(
                    "Requested page offset (" + offset + ") exceeds maximum allowed depth of " + MAX_PAGE_OFFSET
            );
        }
        return transactionService.listActiveAndUpcomingInTx(page, size);
    }

    public Map<UUID, ActiveFlashSale> findActiveSalesByProductId(Collection<UUID> productIds) {
        return transactionService.findActiveSalesByProductId(productIds);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void reserveSaleStock(UUID productId, UUID flashSaleId, int quantity) {
        transactionService.reserveSaleStockInCurrentTx(productId, flashSaleId, quantity);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void reserveUserAllowance(UUID flashSaleId, UUID productId, UUID userId, int quantity, int perUserLimit) {
        transactionService.reserveUserAllowanceInCurrentTx(flashSaleId, productId, userId, quantity, perUserLimit);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void releaseSaleStock(UUID flashSaleId, int quantity) {
        transactionService.releaseSaleStockInCurrentTx(flashSaleId, quantity);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void releaseUserAllowance(UUID flashSaleId, UUID userId, int quantity) {
        transactionService.releaseUserAllowanceInCurrentTx(flashSaleId, userId, quantity);
    }

    public record ActiveFlashSale(
            UUID saleId,
            UUID productId,
            long salePriceCents,
            String currency,
            int saleQuantity,
            int reservedQuantity,
            int perUserLimit,
            Instant startsAt,
            Instant endsAt
    ) {
    }
}
