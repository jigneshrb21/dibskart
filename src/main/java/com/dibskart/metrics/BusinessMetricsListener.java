package com.dibskart.metrics;

import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
class BusinessMetricsListener {

    private final DibskartMetrics metrics;

    BusinessMetricsListener(DibskartMetrics metrics) {
        this.metrics = metrics;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void onOrderOutcome(BusinessMetricsEvent.OrderOutcomeRecorded event) {
        metrics.recordOrderOutcome(event.outcome());
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void onPaymentOutcome(BusinessMetricsEvent.PaymentOutcomeRecorded event) {
        metrics.recordPaymentOutcome(event.outcome());
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void onRefundOutcome(BusinessMetricsEvent.RefundOutcomeRecorded event) {
        metrics.recordRefundOutcome(event.outcome());
    }
}
