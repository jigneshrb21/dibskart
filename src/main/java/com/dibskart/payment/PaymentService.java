package com.dibskart.payment;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.PaymentRefundRequestedEvent;
import com.dibskart.common.event.PaymentRequestedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentTransactionService paymentTransactionService;
    private final PaymentGateway paymentGateway;

    PaymentService(PaymentTransactionService paymentTransactionService, PaymentGateway paymentGateway) {
        this.paymentTransactionService = paymentTransactionService;
        this.paymentGateway = paymentGateway;
    }

    public void handlePaymentRequested(PaymentRequestedEvent event) {
        var payload = event.payload();
        if (payload == null
                || payload.orderId() == null
                || payload.amountCents() <= 0
                || payload.currency() == null
                || payload.currency().trim().length() != 3) {
            throw new NonRetryableMessageException("Invalid PaymentRequested payload for event " + event.eventId());
        }

        String normalizedCurrency = payload.currency().trim().toUpperCase(Locale.ROOT);
        Optional<PaymentEntity> claimed = paymentTransactionService.claimPayment(
                payload.orderId(),
                event.eventId(),
                payload.amountCents(),
                normalizedCurrency
        );
        if (claimed.isEmpty()) {
            log.debug("Skipping PaymentRequested for order {} (already finalized or not eligible for a new charge)",
                    payload.orderId());
            return;
        }

        chargeAndSave(payload.orderId(), payload.amountCents(), normalizedCurrency);
    }

    public void handlePaymentRefundRequested(PaymentRefundRequestedEvent event) {
        var payload = event.payload();
        if (payload == null
                || payload.orderId() == null
                || payload.amountCents() <= 0
                || payload.currency() == null
                || payload.currency().trim().length() != 3
                || payload.reason() == null
                || payload.reason().isBlank()) {
            throw new NonRetryableMessageException("Invalid PaymentRefundRequested payload for event " + event.eventId());
        }

        String normalizedCurrency = payload.currency().trim().toUpperCase(Locale.ROOT);
        Optional<PaymentTransactionService.RefundClaim> claimed = paymentTransactionService.claimRefund(
                payload.orderId(),
                event.eventId(),
                payload.amountCents(),
                normalizedCurrency,
                payload.reason()
        );
        if (claimed.isEmpty()) {
            log.debug("Skipping PaymentRefundRequested for order {} because refund is already finalized",
                    payload.orderId());
            return;
        }

        refundAndSave(
                payload.orderId(),
                claimed.get().paymentId(),
                claimed.get().gatewayReference(),
                payload.amountCents(),
                normalizedCurrency,
                payload.reason()
        );
    }

    public RecoveryResult recoverStaleProcessing(long staleAgeMs, int batchSize) {
        List<PaymentTransactionService.StalePayment> stalePayments =
                paymentTransactionService.findStaleProcessingPayments(staleAgeMs, batchSize);
        int recoveredPayments = 0;
        for (PaymentTransactionService.StalePayment stale : stalePayments) {
            try {
                chargeAndSave(stale.orderId(), stale.amountCents(), stale.currency());
                recoveredPayments++;
            } catch (Exception ex) {
                log.warn("Failed recovering stale PROCESSING payment for order {}: {}",
                        stale.orderId(), ex.getMessage());
            }
        }

        List<PaymentTransactionService.StaleRefund> staleRefunds =
                paymentTransactionService.findStaleProcessingRefunds(staleAgeMs, batchSize);
        int recoveredRefunds = 0;
        for (PaymentTransactionService.StaleRefund stale : staleRefunds) {
            try {
                refundAndSave(
                        stale.orderId(),
                        stale.paymentId(),
                        stale.gatewayReference(),
                        stale.amountCents(),
                        stale.currency(),
                        stale.reason()
                );
                recoveredRefunds++;
            } catch (Exception ex) {
                log.warn("Failed recovering stale PROCESSING refund for order {}: {}",
                        stale.orderId(), ex.getMessage());
            }
        }

        return new RecoveryResult(recoveredPayments, recoveredRefunds);
    }

    private void chargeAndSave(UUID orderId, long amountCents, String currency) {
        // Gateway calls must happen outside any database transaction.
        PaymentGateway.ChargeResult result = paymentGateway.charge(new PaymentGateway.ChargeRequest(
                orderId.toString(),
                orderId,
                amountCents,
                currency
        ));
        paymentTransactionService.recordChargeResult(orderId, result);
    }

    private void refundAndSave(
            UUID orderId,
            UUID paymentId,
            String gatewayReference,
            long amountCents,
            String currency,
            String reason
    ) {
        // Gateway calls must happen outside any database transaction.
        PaymentGateway.RefundResult result = paymentGateway.refund(new PaymentGateway.RefundRequest(
                "refund:" + orderId,
                orderId,
                paymentId,
                gatewayReference,
                amountCents,
                currency,
                reason
        ));
        paymentTransactionService.recordRefundResult(orderId, result);
    }

    public record RecoveryResult(int recoveredPayments, int recoveredRefunds) {
    }
}
