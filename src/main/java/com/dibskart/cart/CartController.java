package com.dibskart.cart;

import com.dibskart.auth.InvalidCredentialsException;
import com.dibskart.order.OrderPlacementResult;
import com.dibskart.order.OrderResponse;
import com.dibskart.ratelimit.RateLimiterService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/cart")
class CartController {

    private final CartService cartService;
    private final RateLimiterService rateLimiterService;

    CartController(CartService cartService, RateLimiterService rateLimiterService) {
        this.cartService = cartService;
        this.rateLimiterService = rateLimiterService;
    }

    @GetMapping
    ResponseEntity<CartResponse> getCart(@AuthenticationPrincipal Jwt jwt) {
        return ResponseEntity.ok(cartService.getCart(requireUserId(jwt)));
    }

    @PutMapping("/items/{productId}")
    ResponseEntity<CartResponse> setItemQuantity(
            @AuthenticationPrincipal Jwt jwt,
            @PathVariable UUID productId,
            @Valid @RequestBody SetCartItemRequest request
    ) {
        return ResponseEntity.ok(cartService.setItemQuantity(requireUserId(jwt), productId, request.quantity()));
    }

    @DeleteMapping("/items/{productId}")
    ResponseEntity<CartResponse> removeItem(
            @AuthenticationPrincipal Jwt jwt,
            @PathVariable UUID productId
    ) {
        return ResponseEntity.ok(cartService.removeItem(requireUserId(jwt), productId));
    }

    @DeleteMapping
    ResponseEntity<Void> clearCart(@AuthenticationPrincipal Jwt jwt) {
        cartService.clearCart(requireUserId(jwt));
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/checkout")
    ResponseEntity<OrderResponse> checkout(
            @AuthenticationPrincipal Jwt jwt,
            @RequestHeader("Idempotency-Key") String idempotencyKey
    ) {
        UUID userId = requireUserId(jwt);
        rateLimiterService.checkCheckout(userId);
        OrderPlacementResult result = cartService.checkout(userId, idempotencyKey);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(result.order());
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
