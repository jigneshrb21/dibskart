package com.dibskart.payment;

import java.util.UUID;

public interface PaymentGateway {

    ChargeResult charge(ChargeRequest request);

    RefundResult refund(RefundRequest request);

    record ChargeRequest(
            String idempotencyKey,
            UUID orderId,
            long amountCents,
            String currency
    ) {
    }

    record ChargeResult(
            boolean approved,
            String gatewayReference,
            String failureReason
    ) {
    }

    record RefundRequest(
            String idempotencyKey,
            UUID orderId,
            UUID paymentId,
            String gatewayReference,
            long amountCents,
            String currency,
            String reason
    ) {
    }

    record RefundResult(
            String refundReference
    ) {
    }
}
