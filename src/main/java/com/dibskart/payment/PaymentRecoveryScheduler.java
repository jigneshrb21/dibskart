package com.dibskart.payment;

import com.dibskart.order.PaymentProperties;
import com.dibskart.outbox.KafkaTopicProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class PaymentRecoveryScheduler {

    private static final int MAX_DRAIN_ITERATIONS = 20;

    private final PaymentService paymentService;
    private final PaymentProperties paymentProperties;

    PaymentRecoveryScheduler(
            PaymentService paymentService,
            PaymentProperties paymentProperties,
            KafkaTopicProperties topicProperties
    ) {
        validateRecoveryAgeBudget(paymentProperties, topicProperties);
        this.paymentService = paymentService;
        this.paymentProperties = paymentProperties;
    }

    static void validateRecoveryAgeBudget(
            PaymentProperties paymentProperties,
            KafkaTopicProperties topicProperties
    ) {
        if (paymentProperties.recoveryBatchSize() < 1) {
            throw new IllegalStateException("dibskart.payment.recovery-batch-size must be >= 1");
        }
        long worstCaseRetryMs = computeWorstCaseConsumerRetryMs(topicProperties.consumer().retry());
        if (paymentProperties.processingRecoveryAgeMs() <= worstCaseRetryMs) {
            throw new IllegalStateException(
                    "dibskart.payment.processing-recovery-age-ms (" + paymentProperties.processingRecoveryAgeMs()
                            + ") must be > worst-case consumer retry window (" + worstCaseRetryMs + " ms)"
            );
        }
    }

    static long computeWorstCaseConsumerRetryMs(KafkaTopicProperties.Consumer.Retry retry) {
        long total = 0L;
        for (int i = 0; i < retry.maxRetries(); i++) {
            double rawDelay = retry.initialIntervalMs() * Math.pow(retry.multiplier(), i);
            long bounded = Math.min(retry.maxIntervalMs(), Math.round(rawDelay));
            total += bounded;
        }
        return total;
    }

    @Scheduled(fixedDelayString = "${dibskart.payment.recovery-poll-interval-ms:5000}")
    public void scheduledRecoverStaleProcessing() {
        if (!paymentProperties.recoverySchedulerEnabled()) {
            return;
        }
        int batchSize = paymentProperties.recoveryBatchSize();
        long staleAgeMs = paymentProperties.processingRecoveryAgeMs();
        for (int i = 0; i < MAX_DRAIN_ITERATIONS; i++) {
            PaymentService.RecoveryResult result = paymentService.recoverStaleProcessing(staleAgeMs, batchSize);
            if (result.recoveredPayments() < batchSize && result.recoveredRefunds() < batchSize) {
                break;
            }
        }
    }
}
