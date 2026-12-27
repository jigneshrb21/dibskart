package com.dibskart.order;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Explicit order lifecycle state machine.
 *
 * <p>Phase 3 starts placed orders in {@link #PENDING_PAYMENT} and transitions them to
 * {@link #CONFIRMED}, {@link #CANCELLED}, or {@link #EXPIRED}.
 */
public enum OrderStatus {
    CREATED,
    PENDING_PAYMENT,
    CONFIRMED,
    CANCELLED,
    EXPIRED;

    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED_TRANSITIONS = Map.of(
            CREATED, EnumSet.of(PENDING_PAYMENT, CONFIRMED, CANCELLED),
            PENDING_PAYMENT, EnumSet.of(CONFIRMED, CANCELLED, EXPIRED),
            CONFIRMED, EnumSet.noneOf(OrderStatus.class),
            CANCELLED, EnumSet.noneOf(OrderStatus.class),
            EXPIRED, EnumSet.noneOf(OrderStatus.class)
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
