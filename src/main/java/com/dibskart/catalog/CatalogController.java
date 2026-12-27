package com.dibskart.catalog;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/products")
class CatalogController {

    private final CatalogService catalogService;

    CatalogController(CatalogService catalogService) {
        this.catalogService = catalogService;
    }

    @GetMapping
    ResponseEntity<ProductPageResponse> listProducts(
            @RequestParam(required = false) String q,
            @RequestParam(required = false) Long minPrice,
            @RequestParam(required = false) Long maxPrice,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + CatalogService.DEFAULT_PAGE_SIZE) int size,
            @RequestParam(required = false) String sort
    ) {
        return ResponseEntity.ok(catalogService.browseProducts(q, minPrice, maxPrice, page, size, sort));
    }

    @GetMapping("/{productId}")
    ResponseEntity<CatalogProductResponse> getProduct(@PathVariable UUID productId) {
        return ResponseEntity.ok(catalogService.getProduct(productId));
    }
}
