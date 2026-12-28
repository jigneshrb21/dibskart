package com.dibskart.order;

import java.util.Optional;
import java.util.UUID;

public interface OrderPaymentEligibilityService {

    ChargeEligibility checkChargeEligibility(UUID orderId);

    Optional<UUID> findOrderUserId(UUID orderId);

    enum Decision {
        ELIGIBLE,
        ORDER_NOT_FOUND,
        NOT_PENDING_PAYMENT,
        DEADLINE_PASSED
    }

    record ChargeEligibility(Decision decision, String currentStatus) {

        public boolean isEligible() {
            return decision == Decision.ELIGIBLE;
        }
    }
}
