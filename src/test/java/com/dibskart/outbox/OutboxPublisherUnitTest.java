package com.dibskart.outbox;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxPublisherUnitTest {

    @Test
    void consistentTimeoutBudgetPassesValidation() {
        OutboxProperties valid = new OutboxProperties(true, 500, 10, 30, 1500, 1000, 15000);
        assertThatCode(() -> OutboxPublisher.validateTimeoutBudget(valid, 1000, 1200))
                .doesNotThrowAnyException();
    }

    @Test
    void sendTimeoutSmallerThanDeliveryTimeoutFailsValidation() {
        OutboxProperties invalid = new OutboxProperties(true, 500, 10, 30, 1000, 1000, 15000);
        assertThatThrownBy(() -> OutboxPublisher.validateTimeoutBudget(invalid, 1000, 1200))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("send-timeout-ms");
    }

    @Test
    void batchBudgetExceedingLeaseFailsValidation() {
        OutboxProperties invalid = new OutboxProperties(true, 500, 20, 30, 1500, 1000, 15000);
        assertThatThrownBy(() -> OutboxPublisher.validateTimeoutBudget(invalid, 1000, 1200))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("lease duration");
    }
}
