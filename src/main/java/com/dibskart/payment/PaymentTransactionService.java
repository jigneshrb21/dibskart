package com.dibskart.payment;

import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.dibskart.outbox.OutboxService;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentTransactionService {

    private final PaymentRepository paymentRepository;
    private final PaymentRefundRepository paymentRefundRepository;
    private final OutboxService outboxService;

    PaymentTransactionService(
            PaymentRepository paymentRepository,
            PaymentRefundRepository paymentRefundRepository,
            OutboxService outboxService
    ) {
        this.paymentRepository = paymentRepository;
        this.paymentRefundRepository = paymentRefundRepository;
        this.outboxService = outboxService;
    }

    @Transactional
    public Optional<PaymentEntity> claimPayment(
            UUID orderId,
            UUID requestEventId,
            long amountCents,
            String currency
    ) {
        paymentRepository.insertProcessingIfAbsent(
                UUID.randomUUID(),
                orderId,
                requestEventId,
                amountCents,
                currency
        );
        PaymentEntity current = paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new IllegalStateException("Payment row missing after claim for order " + orderId));
        if (current.getStatus() != PaymentStatus.PROCESSING) {
            return Optional.empty();
        }
        return Optional.of(current);
    }

    @Transactional
    public void recordChargeResult(UUID orderId, PaymentGateway.ChargeResult result) {
        if (result.approved()) {
            Optional<PaymentEntity> updated = paymentRepository.markSucceeded(orderId, result.gatewayReference());
            updated.ifPresent(payment -> outboxService.enqueuePaymentSucceeded(
                    new PaymentSucceededEvent.Payload(
                            payment.getId(),
                            payment.getOrderId(),
                            payment.getAmountCents(),
                            payment.getCurrency(),
                            payment.getGatewayReference()
                    )
            ));
            return;
        }

        String reason = (result.failureReason() == null || result.failureReason().isBlank())
                ? "PAYMENT_DECLINED"
                : result.failureReason();
        Optional<PaymentEntity> updated = paymentRepository.markDeclined(orderId, reason);
        updated.ifPresent(payment -> outboxService.enqueuePaymentFailed(
                new PaymentFailedEvent.Payload(
                        payment.getId(),
                        payment.getOrderId(),
                        payment.getAmountCents(),
                        payment.getCurrency(),
                        payment.getFailureReason()
                )
        ));
    }

    @Transactional
    public Optional<RefundClaim> claimRefund(
            UUID orderId,
            UUID requestEventId,
            long amountCents,
            String currency,
            String reason
    ) {
        PaymentEntity payment = paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new IllegalStateException("Cannot refund missing payment for order " + orderId));

        paymentRefundRepository.insertProcessingIfAbsent(
                UUID.randomUUID(),
                orderId,
                payment.getId(),
                requestEventId,
                amountCents,
                currency,
                reason
        );

        PaymentRefundEntity refund = paymentRefundRepository.findByOrderId(orderId)
                .orElseThrow(() -> new IllegalStateException("Refund row missing after claim for order " + orderId));

        if (refund.getStatus() != PaymentRefundStatus.PROCESSING) {
            return Optional.empty();
        }

        return Optional.of(new RefundClaim(payment.getId(), payment.getGatewayReference()));
    }

    @Transactional
    public void recordRefundResult(UUID orderId, PaymentGateway.RefundResult result) {
        Optional<PaymentRefundEntity> updated = paymentRefundRepository.markRefunded(orderId, result.refundReference());
        if (updated.isPresent()) {
            paymentRepository.markRefunded(orderId, result.refundReference());
        }
    }

    public record RefundClaim(UUID paymentId, String gatewayReference) {
    }
}
