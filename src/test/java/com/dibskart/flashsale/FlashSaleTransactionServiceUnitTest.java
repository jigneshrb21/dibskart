package com.dibskart.flashsale;

import com.dibskart.product.ProductLookupService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FlashSaleTransactionServiceUnitTest {

    @Mock
    private FlashSaleRepository flashSaleRepository;

    @Mock
    private FlashSaleUserPurchaseRepository userPurchaseRepository;

    @Mock
    private ProductLookupService productLookupService;

    private FlashSaleTransactionService service;

    @BeforeEach
    void setUp() {
        service = new FlashSaleTransactionService(flashSaleRepository, userPurchaseRepository, productLookupService);
    }

    @Test
    void releaseSaleStockThrowsWhenZeroRowsUpdated() {
        UUID saleId = UUID.randomUUID();
        when(flashSaleRepository.releaseSaleStock(saleId, 2)).thenReturn(0);

        assertThatThrownBy(() -> service.releaseSaleStockInCurrentTx(saleId, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(saleId.toString());
    }

    @Test
    void releaseUserAllowanceThrowsWhenZeroRowsUpdated() {
        UUID saleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        when(userPurchaseRepository.releaseUserAllowance(saleId, userId, 2)).thenReturn(0);

        assertThatThrownBy(() -> service.releaseUserAllowanceInCurrentTx(saleId, userId, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(saleId.toString())
                .hasMessageContaining(userId.toString());
    }
}
