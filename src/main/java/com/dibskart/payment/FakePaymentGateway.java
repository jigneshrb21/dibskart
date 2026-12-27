package com.dibskart.payment;

import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

@Component
public class FakePaymentGateway implements PaymentGateway {

    private final ConcurrentHashMap<String, ChargeResult> chargeResults = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RefundResult> refundResults = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> chargeExecutions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> refundExecutions = new ConcurrentHashMap<>();

    private volatile Function<ChargeRequest, ChargeResult> chargeBehavior =
            request -> new ChargeResult(true, "gw-pay-" + UUID.randomUUID(), null);
    private volatile Function<RefundRequest, RefundResult> refundBehavior =
            request -> new RefundResult("gw-ref-" + UUID.randomUUID());

    @Override
    public ChargeResult charge(ChargeRequest request) {
        return chargeResults.computeIfAbsent(request.idempotencyKey(), key -> {
            chargeExecutions.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
            return chargeBehavior.apply(request);
        });
    }

    @Override
    public RefundResult refund(RefundRequest request) {
        return refundResults.computeIfAbsent(request.idempotencyKey(), key -> {
            refundExecutions.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
            return refundBehavior.apply(request);
        });
    }

    public int getChargeExecutionCount(String idempotencyKey) {
        AtomicInteger counter = chargeExecutions.get(idempotencyKey);
        return counter == null ? 0 : counter.get();
    }

    public int getRefundExecutionCount(String idempotencyKey) {
        AtomicInteger counter = refundExecutions.get(idempotencyKey);
        return counter == null ? 0 : counter.get();
    }

    public void setChargeBehavior(Function<ChargeRequest, ChargeResult> chargeBehavior) {
        this.chargeBehavior = chargeBehavior;
    }

    public void setRefundBehavior(Function<RefundRequest, RefundResult> refundBehavior) {
        this.refundBehavior = refundBehavior;
    }

    public void reset() {
        chargeResults.clear();
        refundResults.clear();
        chargeExecutions.clear();
        refundExecutions.clear();
        chargeBehavior = request -> new ChargeResult(true, "gw-pay-" + UUID.randomUUID(), null);
        refundBehavior = request -> new RefundResult("gw-ref-" + UUID.randomUUID());
    }
}
