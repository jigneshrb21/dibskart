package com.dibskart.flashsale;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

public class FlashSaleUserPurchaseId implements Serializable {

    private UUID flashSaleId;
    private UUID userId;

    protected FlashSaleUserPurchaseId() {
    }

    public FlashSaleUserPurchaseId(UUID flashSaleId, UUID userId) {
        this.flashSaleId = flashSaleId;
        this.userId = userId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FlashSaleUserPurchaseId that)) {
            return false;
        }
        return Objects.equals(flashSaleId, that.flashSaleId) && Objects.equals(userId, that.userId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(flashSaleId, userId);
    }
}
