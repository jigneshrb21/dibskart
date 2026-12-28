package com.dibskart.payment;

import com.dibskart.order.OrderPaymentEligibilityService;
import com.dibskart.outbox.OutboxService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentTransactionServiceUnitTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private PaymentRefundRepository paymentRefundRepository;

    @Mock
    private OrderPaymentEligibilityService orderPaymentEligibilityService;

    @Mock
    private OutboxService outboxService;

    @Mock
    private ApplicationEventPublisher eventPublisher;

    private PaymentTransactionService service;

    @BeforeEach
    void setUp() {
        service = new PaymentTransactionService(
                paymentRepository,
                paymentRefundRepository,
                orderPaymentEligibilityService,
                outboxService,
                eventPublisher
        );
    }

    @Test
    void claimPaymentSkipsNewChargeWhenOrderMissingOrNotPendingOrPastDeadline() {
        UUID missingOrder = UUID.randomUUID();
        UUID cancelledOrder = UUID.randomUUID();
        UUID deadlineOrder = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        when(paymentRepository.findByOrderId(any())).thenReturn(Optional.empty());
        when(orderPaymentEligibilityService.checkChargeEligibility(missingOrder))
                .thenReturn(new OrderPaymentEligibilityService.ChargeEligibility(
                        OrderPaymentEligibilityService.Decision.ORDER_NOT_FOUND, null
                ));
        when(orderPaymentEligibilityService.checkChargeEligibility(cancelledOrder))
                .thenReturn(new OrderPaymentEligibilityService.ChargeEligibility(
                        OrderPaymentEligibilityService.Decision.NOT_PENDING_PAYMENT, "CANCELLED"
                ));
        when(orderPaymentEligibilityService.checkChargeEligibility(deadlineOrder))
                .thenReturn(new OrderPaymentEligibilityService.ChargeEligibility(
                        OrderPaymentEligibilityService.Decision.DEADLINE_PASSED, "PENDING_PAYMENT"
                ));

        assertThat(service.claimPayment(missingOrder, eventId, 1000L, "USD")).isEmpty();
        assertThat(service.claimPayment(cancelledOrder, eventId, 1000L, "USD")).isEmpty();
        assertThat(service.claimPayment(deadlineOrder, eventId, 1000L, "USD")).isEmpty();

        verify(paymentRepository, never()).insertProcessingIfAbsent(any(), any(), any(), anyLong(), any());
    }

    @Test
    void claimPaymentRetriesExistingProcessingRowWithoutCheckingNewChargeEligibility() {
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        PaymentEntity existing = org.mockito.Mockito.mock(PaymentEntity.class);
        when(existing.getStatus()).thenReturn(PaymentStatus.PROCESSING);
        when(paymentRepository.findByOrderId(orderId)).thenReturn(Optional.of(existing));

        Optional<PaymentEntity> claimed = service.claimPayment(orderId, eventId, 1000L, "USD");

        assertThat(claimed).contains(existing);
        verify(orderPaymentEligibilityService, never()).checkChargeEligibility(any());
        verify(paymentRepository, never()).insertProcessingIfAbsent(any(), any(), any(), anyLong(), any());
    }
}
