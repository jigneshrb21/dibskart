package com.dibskart.order;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderStatusTest {

    @Test
    void createdCanTransitionToConfirmedAndCancelled() {
        assertThat(OrderStatus.CREATED.canTransitionTo(OrderStatus.CONFIRMED)).isTrue();
        assertThat(OrderStatus.CREATED.canTransitionTo(OrderStatus.CANCELLED)).isTrue();
        assertThat(OrderStatus.CREATED.transitionTo(OrderStatus.CONFIRMED)).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(OrderStatus.CREATED.transitionTo(OrderStatus.CANCELLED)).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    void createdCannotTransitionToCreatedOrNull() {
        assertThat(OrderStatus.CREATED.canTransitionTo(OrderStatus.CREATED)).isFalse();
        assertThat(OrderStatus.CREATED.canTransitionTo(null)).isFalse();

        assertThatThrownBy(() -> OrderStatus.CREATED.transitionTo(OrderStatus.CREATED))
                .isInstanceOf(InvalidOrderStateTransitionException.class);
        assertThatThrownBy(() -> OrderStatus.CREATED.transitionTo(null))
                .isInstanceOf(InvalidOrderStateTransitionException.class);
    }

    @Test
    void confirmedAndCancelledAreTerminalInPhaseOne() {
        for (OrderStatus terminal : new OrderStatus[]{OrderStatus.CONFIRMED, OrderStatus.CANCELLED}) {
            for (OrderStatus target : OrderStatus.values()) {
                assertThat(terminal.canTransitionTo(target)).isFalse();
                assertThatThrownBy(() -> terminal.transitionTo(target))
                        .isInstanceOf(InvalidOrderStateTransitionException.class);
            }
        }
    }
}
