package com.dibskart.catalog;

import com.dibskart.common.event.CatalogChangedEvent;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
class CatalogCacheInvalidationListener {

    private final CatalogCacheService cacheService;

    CatalogCacheInvalidationListener(CatalogCacheService cacheService) {
        this.cacheService = cacheService;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void onCatalogChanged(CatalogChangedEvent event) {
        cacheService.evictAfterCommit(event.productId());
    }
}
