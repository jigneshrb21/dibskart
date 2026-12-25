package com.dibskart.product;

import java.util.UUID;

public interface ProductLookupService {

    ProductSnapshot getRequiredProduct(UUID productId);

    boolean existsById(UUID productId);
}
