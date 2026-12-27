package com.dibskart.order;

import java.util.UUID;

public interface OrderPaymentEligibilityService {

    ChargeEligibility checkChargeEligibility(UUID orderId);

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
