package com.dibskart.order;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OrderExpiryScheduler {

    private static final int MAX_DRAIN_ITERATIONS = 20;

    private final OrderSagaService orderSagaService;
    private final PaymentProperties paymentProperties;

    OrderExpiryScheduler(OrderSagaService orderSagaService, PaymentProperties paymentProperties) {
        this.orderSagaService = orderSagaService;
        this.paymentProperties = paymentProperties;
    }

    @Scheduled(fixedDelayString = "${dibskart.payment.expiry-poll-interval-ms:500}")
    public void scheduledExpireOrders() {
        if (!paymentProperties.expirySchedulerEnabled()) {
            return;
        }
        int batchSize = Math.max(1, paymentProperties.expiryBatchSize());
        for (int i = 0; i < MAX_DRAIN_ITERATIONS; i++) {
            int expired = orderSagaService.expireTimedOutOrders(batchSize);
            if (expired < batchSize) {
                break;
            }
        }
    }
}
