package com.dibskart.product;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

interface ProductRepository extends JpaRepository<ProductEntity, UUID> {

    boolean existsBySku(String sku);
}
