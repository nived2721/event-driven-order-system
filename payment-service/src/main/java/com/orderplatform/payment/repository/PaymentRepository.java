package com.orderplatform.payment.repository;

import com.orderplatform.payment.model.Payment;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface PaymentRepository extends JpaRepository<Payment, String> {
    Optional<Payment> findBySagaId(String sagaId);
    Optional<Payment> findByOrderId(String orderId);
}
