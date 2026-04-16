package com.orderplatform.payment.model;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments", indexes = {
    @Index(name = "idx_payment_order", columnList = "orderId"),
    @Index(name = "idx_payment_saga", columnList = "sagaId")
})
public class Payment {

    @Id
    @Column(length = 36)
    private String id;

    @Column(nullable = false, length = 36)
    private String orderId;

    @Column(nullable = false, length = 36)
    private String sagaId;

    @Column(nullable = false)
    private String customerId;

    @Column(nullable = false)
    private double amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    protected Payment() {}

    public static Payment reserve(String orderId, String sagaId, String customerId, double amount) {
        var payment = new Payment();
        payment.id = UUID.randomUUID().toString();
        payment.orderId = orderId;
        payment.sagaId = sagaId;
        payment.customerId = customerId;
        payment.amount = amount;
        payment.status = PaymentStatus.RESERVED;
        payment.createdAt = Instant.now();
        payment.updatedAt = Instant.now();
        return payment;
    }

    public void confirm() {
        this.status = PaymentStatus.CONFIRMED;
        this.updatedAt = Instant.now();
    }

    public void rollback() {
        this.status = PaymentStatus.ROLLED_BACK;
        this.updatedAt = Instant.now();
    }

    public String getId() { return id; }
    public String getOrderId() { return orderId; }
    public String getSagaId() { return sagaId; }
    public String getCustomerId() { return customerId; }
    public double getAmount() { return amount; }
    public PaymentStatus getStatus() { return status; }

    public enum PaymentStatus {
        RESERVED, CONFIRMED, ROLLED_BACK, FAILED
    }
}
