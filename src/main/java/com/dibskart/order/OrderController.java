package com.dibskart.order;

import com.dibskart.auth.InvalidCredentialsException;
import com.dibskart.ratelimit.RateLimiterService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/orders")
class OrderController {

    private final OrderService orderService;
    private final RateLimiterService rateLimiterService;

    OrderController(OrderService orderService, RateLimiterService rateLimiterService) {
        this.orderService = orderService;
        this.rateLimiterService = rateLimiterService;
    }

    @PostMapping
    ResponseEntity<OrderResponse> placeOrder(
            @AuthenticationPrincipal Jwt jwt,
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody PlaceOrderRequest request
    ) {
        UUID userId = requireUserId(jwt);
        rateLimiterService.checkCheckout(userId);
        OrderPlacementResult result = orderService.placeOrder(userId, idempotencyKey, request);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(result.order());
    }

    @GetMapping
    ResponseEntity<OrderPageResponse> listOrders(
            @AuthenticationPrincipal Jwt jwt,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + OrderService.DEFAULT_PAGE_SIZE) int size
    ) {
        UUID userId = requireUserId(jwt);
        return ResponseEntity.ok(orderService.listOrders(userId, page, size));
    }

    @GetMapping("/{orderId}")
    ResponseEntity<OrderResponse> getOrder(
            @AuthenticationPrincipal Jwt jwt,
            @PathVariable UUID orderId
    ) {
        UUID userId = requireUserId(jwt);
        return ResponseEntity.ok(orderService.getOrder(userId, orderId));
    }

    private UUID requireUserId(Jwt jwt) {
        if (jwt == null || jwt.getSubject() == null || jwt.getSubject().isBlank()) {
            throw new InvalidCredentialsException();
        }
        try {
            return UUID.fromString(jwt.getSubject());
        } catch (IllegalArgumentException ex) {
            throw new InvalidCredentialsException();
        }
    }
}
