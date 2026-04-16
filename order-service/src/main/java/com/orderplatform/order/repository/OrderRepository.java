package com.orderplatform.order.repository;

import com.orderplatform.order.model.Order;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<Order, String> {
    Optional<Order> findByIdempotencyKey(String idempotencyKey);
    Optional<Order> findBySagaId(String sagaId);
}
