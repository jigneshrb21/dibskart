package com.dibskart.order;

import com.dibskart.common.error.DomainException;
import org.springframework.http.HttpStatus;

public class InvalidOrderStateTransitionException extends DomainException {

    public InvalidOrderStateTransitionException(OrderStatus from, OrderStatus to) {
        super(
                HttpStatus.CONFLICT,
                "INVALID_ORDER_STATE_TRANSITION",
                "Cannot transition order status from " + from + " to " + to
        );
    }
}
