package com.dibskart.order;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Explicit order lifecycle state machine.
 *
 * <p>Phase 1 supports CREATED -> CONFIRMED | CANCELLED.
 * Phase 2 can introduce PENDING_PAYMENT, PAID, and EXPIRED into {@link #ALLOWED_TRANSITIONS}
 * (for example: CREATED -> PENDING_PAYMENT -> PAID -> CONFIRMED, or PENDING_PAYMENT -> EXPIRED).
 */
public enum OrderStatus {
    CREATED,
    CONFIRMED,
    CANCELLED;

    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED_TRANSITIONS = Map.of(
            CREATED, EnumSet.of(CONFIRMED, CANCELLED),
            CONFIRMED, EnumSet.noneOf(OrderStatus.class),
            CANCELLED, EnumSet.noneOf(OrderStatus.class)
    );

    public boolean canTransitionTo(OrderStatus next) {
        return next != null && ALLOWED_TRANSITIONS.getOrDefault(this, Set.of()).contains(next);
    }

    public OrderStatus transitionTo(OrderStatus next) {
        if (!canTransitionTo(next)) {
            throw new InvalidOrderStateTransitionException(this, next);
        }
        return next;
    }
}
