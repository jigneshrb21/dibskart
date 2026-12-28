package com.dibskart.payment;

import com.dibskart.common.event.OrderNotificationEvent;
import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.dibskart.metrics.BusinessMetricsEvent;
import com.dibskart.order.OrderPaymentEligibilityService;
import com.dibskart.outbox.OutboxService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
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

    private static final Logger log = LoggerFactory.getLogger(PaymentTransactionService.class);

    private final PaymentRepository paymentRepository;
    private final PaymentRefundRepository paymentRefundRepository;
    private final OrderPaymentEligibilityService orderPaymentEligibilityService;
    private final OutboxService outboxService;
    private final ApplicationEventPublisher eventPublisher;

    PaymentTransactionService(
            PaymentRepository paymentRepository,
            PaymentRefundRepository paymentRefundRepository,
            OrderPaymentEligibilityService orderPaymentEligibilityService,
            OutboxService outboxService,
            ApplicationEventPublisher eventPublisher
    ) {
        this.paymentRepository = paymentRepository;
        this.paymentRefundRepository = paymentRefundRepository;
        this.orderPaymentEligibilityService = orderPaymentEligibilityService;
        this.outboxService = outboxService;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public Optional<PaymentEntity> claimPayment(
            UUID orderId,
            UUID requestEventId,
            long amountCents,
            String currency
    ) {
        Optional<PaymentEntity> existing = paymentRepository.findByOrderId(orderId);
        if (existing.isPresent()) {
            PaymentEntity current = existing.get();
            // An already PROCESSING payment must still be retried with the same key even if the deadline
            // has passed or the order expired, because the gateway charge may already have succeeded.
            if (current.getStatus() != PaymentStatus.PROCESSING) {
                return Optional.empty();
            }
            return Optional.of(current);
        }

        OrderPaymentEligibilityService.ChargeEligibility eligibility =
                orderPaymentEligibilityService.checkChargeEligibility(orderId);
        if (!eligibility.isEligible()) {
            switch (eligibility.decision()) {
                case ORDER_NOT_FOUND ->
                        log.warn("Skipping new charge for order {}: order not found", orderId);
                case NOT_PENDING_PAYMENT ->
                        log.info("Skipping new charge for order {}: order status is {} instead of PENDING_PAYMENT",
                                orderId, eligibility.currentStatus());
                case DEADLINE_PASSED ->
                        log.info("Skipping new charge for order {}: payment deadline has already passed", orderId);
                case ELIGIBLE -> {
                }
            }
            return Optional.empty();
        }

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
            updated.ifPresent(payment -> {
                outboxService.enqueuePaymentSucceeded(
                        new PaymentSucceededEvent.Payload(
                                payment.getId(),
                                payment.getOrderId(),
                                payment.getAmountCents(),
                                payment.getCurrency(),
                                payment.getGatewayReference()
                        )
                );
                eventPublisher.publishEvent(new BusinessMetricsEvent.PaymentOutcomeRecorded("succeeded"));
            });
            return;
        }

        String reason = (result.failureReason() == null || result.failureReason().isBlank())
                ? "PAYMENT_DECLINED"
                : result.failureReason();
        Optional<PaymentEntity> updated = paymentRepository.markDeclined(orderId, reason);
        updated.ifPresent(payment -> {
            outboxService.enqueuePaymentFailed(
                    new PaymentFailedEvent.Payload(
                            payment.getId(),
                            payment.getOrderId(),
                            payment.getAmountCents(),
                            payment.getCurrency(),
                            payment.getFailureReason()
                    )
            );
            eventPublisher.publishEvent(new BusinessMetricsEvent.PaymentOutcomeRecorded("declined"));
        });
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
            PaymentRefundEntity refund = updated.get();
            orderPaymentEligibilityService.findOrderUserId(orderId).ifPresent(userId ->
                    outboxService.enqueueOrderNotification(new OrderNotificationEvent.Payload(
                            orderId,
                            userId,
                            "REFUND_COMPLETED",
                            refund.getAmountCents(),
                            refund.getCurrency(),
                            refund.getReason()
                    ))
            );
            eventPublisher.publishEvent(new BusinessMetricsEvent.RefundOutcomeRecorded("completed"));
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
