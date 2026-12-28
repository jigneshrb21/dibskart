package com.dibskart.order;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
class OrderPaymentEligibilityServiceImpl implements OrderPaymentEligibilityService {

    private final OrderRepository orderRepository;

    OrderPaymentEligibilityServiceImpl(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public ChargeEligibility checkChargeEligibility(UUID orderId) {
        Optional<OrderRepository.ChargeEligibilityProjection> row = orderRepository.findChargeEligibility(orderId);
        if (row.isEmpty()) {
            return new ChargeEligibility(Decision.ORDER_NOT_FOUND, null);
        }
        String status = row.get().getStatus();
        if (!OrderStatus.PENDING_PAYMENT.name().equals(status)) {
            return new ChargeEligibility(Decision.NOT_PENDING_PAYMENT, status);
        }
        if (Boolean.TRUE.equals(row.get().getDeadlinePassed())) {
            return new ChargeEligibility(Decision.DEADLINE_PASSED, status);
        }
        return new ChargeEligibility(Decision.ELIGIBLE, status);
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<UUID> findOrderUserId(UUID orderId) {
        return orderRepository.findUserIdById(orderId);
    }
}
