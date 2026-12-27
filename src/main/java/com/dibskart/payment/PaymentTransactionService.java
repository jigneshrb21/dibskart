package com.dibskart.payment;

import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.dibskart.outbox.OutboxService;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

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

    @Transactional(readOnly = true)
    public List<StalePayment> findStaleProcessingPayments(long staleAgeMs, int batchSize) {
        return paymentRepository.findStaleProcessing(staleAgeMs, batchSize).stream()
                .map(p -> new StalePayment(p.getOrderId(), p.getAmountCents(), p.getCurrency()))
                .toList();
    }

    @Transactional(readOnly = true)
    public List<StaleRefund> findStaleProcessingRefunds(long staleAgeMs, int batchSize) {
        List<PaymentRefundEntity> stale = paymentRefundRepository.findStaleProcessing(staleAgeMs, batchSize);
        if (stale.isEmpty()) {
            return List.of();
        }
        List<UUID> paymentIds = stale.stream().map(PaymentRefundEntity::getPaymentId).distinct().toList();
        Map<UUID, PaymentEntity> paymentsById = paymentRepository.findAllById(paymentIds).stream()
                .collect(Collectors.toMap(PaymentEntity::getId, Function.identity()));
        return stale.stream()
                .map(refund -> {
                    PaymentEntity payment = paymentsById.get(refund.getPaymentId());
                    String gatewayRef = payment == null ? null : payment.getGatewayReference();
                    return new StaleRefund(
                            refund.getOrderId(),
                            refund.getPaymentId(),
                            gatewayRef,
                            refund.getAmountCents(),
                            refund.getCurrency(),
                            refund.getReason()
                    );
                })
                .toList();
    }

    public record RefundClaim(UUID paymentId, String gatewayReference) {
    }

    public record StalePayment(UUID orderId, long amountCents, String currency) {
    }

    public record StaleRefund(
            UUID orderId,
            UUID paymentId,
            String gatewayReference,
            long amountCents,
            String currency,
            String reason
    ) {
    }
}
