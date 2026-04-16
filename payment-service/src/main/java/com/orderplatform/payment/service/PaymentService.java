package com.orderplatform.payment.service;

import com.orderplatform.payment.model.Payment;
import com.orderplatform.payment.repository.PaymentRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository paymentRepository;
    private final Counter paymentReservedCounter;
    private final Counter paymentConfirmedCounter;
    private final Counter paymentRolledBackCounter;

    public PaymentService(PaymentRepository paymentRepository, MeterRegistry meterRegistry) {
        this.paymentRepository = paymentRepository;
        this.paymentReservedCounter = meterRegistry.counter("payment.reserved");
        this.paymentConfirmedCounter = meterRegistry.counter("payment.confirmed");
        this.paymentRolledBackCounter = meterRegistry.counter("payment.rolledback");
    }

    /**
     * Reserves payment for an order. In production, this would call a payment gateway.
     * Simulates validation: rejects amounts over $10,000 for demo purposes.
     */
    @Transactional
    public Payment reservePayment(String orderId, String sagaId, String customerId, double amount) {
        // Idempotency: check if already reserved
        var existing = paymentRepository.findBySagaId(sagaId);
        if (existing.isPresent()) {
            log.info("Payment already reserved for saga={}", sagaId);
            return existing.get();
        }

        // Simulate payment validation
        if (amount > 10_000) {
            log.warn("Payment rejected: amount={} exceeds limit for saga={}", amount, sagaId);
            throw new PaymentRejectedException("Amount exceeds maximum limit of $10,000");
        }

        Payment payment = Payment.reserve(orderId, sagaId, customerId, amount);
        paymentRepository.save(payment);
        paymentReservedCounter.increment();

        log.info("Payment reserved: id={}, sagaId={}, amount={}", payment.getId(), sagaId, amount);
        return payment;
    }

    @Transactional
    public void confirmPayment(String sagaId) {
        Payment payment = paymentRepository.findBySagaId(sagaId)
            .orElseThrow(() -> new IllegalStateException("No reserved payment for saga: " + sagaId));

        payment.confirm();
        paymentRepository.save(payment);
        paymentConfirmedCounter.increment();

        log.info("Payment confirmed: id={}, sagaId={}", payment.getId(), sagaId);
    }

    @Transactional
    public void rollbackPayment(String sagaId) {
        var payment = paymentRepository.findBySagaId(sagaId);
        if (payment.isEmpty()) {
            log.warn("No payment to rollback for saga={}", sagaId);
            return;
        }

        payment.get().rollback();
        paymentRepository.save(payment.get());
        paymentRolledBackCounter.increment();

        log.info("Payment rolled back: id={}, sagaId={}", payment.get().getId(), sagaId);
    }

    public static class PaymentRejectedException extends RuntimeException {
        public PaymentRejectedException(String message) { super(message); }
    }
}
