package com.dibskart.common.event;

import java.util.UUID;

public record CatalogChangedEvent(UUID productId) {
}
