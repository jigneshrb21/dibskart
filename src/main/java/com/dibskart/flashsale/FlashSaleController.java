package com.dibskart.flashsale;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/flash-sales")
class FlashSaleController {

    private final FlashSaleService flashSaleService;

    FlashSaleController(FlashSaleService flashSaleService) {
        this.flashSaleService = flashSaleService;
    }

    @PostMapping
    ResponseEntity<FlashSaleResponse> createFlashSale(@Valid @RequestBody CreateFlashSaleRequest request) {
        FlashSaleResponse created = flashSaleService.createFlashSale(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    @GetMapping
    ResponseEntity<FlashSalePageResponse> listFlashSales(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + FlashSaleService.DEFAULT_PAGE_SIZE) int size
    ) {
        return ResponseEntity.ok(flashSaleService.listActiveAndUpcomingSales(page, size));
    }
}
