package com.dibskart.metrics;

public sealed interface BusinessMetricsEvent {

    record OrderOutcomeRecorded(String outcome) implements BusinessMetricsEvent {
    }

    record PaymentOutcomeRecorded(String outcome) implements BusinessMetricsEvent {
    }

    record RefundOutcomeRecorded(String outcome) implements BusinessMetricsEvent {
    }
}
