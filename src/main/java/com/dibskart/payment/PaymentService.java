package com.dibskart.payment;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.PaymentRefundRequestedEvent;
import com.dibskart.common.event.PaymentRequestedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Locale;
import java.util.Optional;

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
            log.debug("Skipping PaymentRequested for order {} because a final payment result is already saved",
                    payload.orderId());
            return;
        }

        // Gateway calls must happen outside any database transaction.
        PaymentGateway.ChargeResult result = paymentGateway.charge(new PaymentGateway.ChargeRequest(
                payload.orderId().toString(),
                payload.orderId(),
                payload.amountCents(),
                normalizedCurrency
        ));

        paymentTransactionService.recordChargeResult(payload.orderId(), result);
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

        // Gateway calls must happen outside any database transaction.
        PaymentGateway.RefundResult result = paymentGateway.refund(new PaymentGateway.RefundRequest(
                "refund:" + payload.orderId(),
                payload.orderId(),
                claimed.get().paymentId(),
                claimed.get().gatewayReference(),
                payload.amountCents(),
                normalizedCurrency,
                payload.reason()
        ));

        paymentTransactionService.recordRefundResult(payload.orderId(), result);
    }
}
