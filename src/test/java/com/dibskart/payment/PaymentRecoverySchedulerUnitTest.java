package com.dibskart.payment;

import com.dibskart.order.PaymentProperties;
import com.dibskart.outbox.KafkaTopicProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentRecoverySchedulerUnitTest {

    private static final KafkaTopicProperties TOPIC_PROPS = new KafkaTopicProperties(
            new KafkaTopicProperties.Topics(
                    "orders.events",
                    "orders.events.DLT",
                    "payments.requests",
                    "payments.requests.DLT",
                    "payments.results",
                    "payments.results.DLT",
                    "notifications",
                    "notifications.DLT",
                    3,
                    1
            ),
            new KafkaTopicProperties.Consumer(
                    "dibskart-payment-processor",
                    "dibskart-order-saga",
                    "dibskart-notifications",
                    new KafkaTopicProperties.Consumer.Retry(1000, 2.0, 10000, 4)
            )
    );

    @Test
    void computesWorstCaseConsumerRetryWindowCorrectly() {
        long retryWindowMs = PaymentRecoveryScheduler.computeWorstCaseConsumerRetryMs(
                TOPIC_PROPS.consumer().retry()
        );
        assertThat(retryWindowMs).isEqualTo(15_000L);
    }

    @Test
    void recoveryAgeLongerThanConsumerRetryWindowPassesValidation() {
        PaymentProperties valid = new PaymentProperties(60_000, true, 500, 50, true, 5000, 30_000, 50);
        assertThatCode(() -> PaymentRecoveryScheduler.validateRecoveryAgeBudget(valid, TOPIC_PROPS))
                .doesNotThrowAnyException();
    }

    @Test
    void recoveryAgeNotLongerThanConsumerRetryWindowFailsValidation() {
        PaymentProperties tooShort = new PaymentProperties(60_000, true, 500, 50, true, 5000, 15_000, 50);
        assertThatThrownBy(() -> PaymentRecoveryScheduler.validateRecoveryAgeBudget(tooShort, TOPIC_PROPS))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("processing-recovery-age-ms");
    }
}
