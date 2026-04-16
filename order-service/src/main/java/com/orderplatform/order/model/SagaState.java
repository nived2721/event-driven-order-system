package com.orderplatform.order.model;

import com.orderplatform.common.event.SagaStep;
import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "saga_state", indexes = {
    @Index(name = "idx_saga_order", columnList = "orderId")
})
public class SagaState {

    @Id
    @Column(length = 36)
    private String sagaId;

    @Column(nullable = false, length = 36)
    private String orderId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaStep currentStep;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaStatus status;

    private boolean paymentReserved;
    private boolean inventoryReserved;
    private boolean paymentConfirmed;

    @Column(length = 500)
    private String failureReason;

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    @Version
    private int version; // Optimistic locking

    protected SagaState() {}

    public static SagaState initiate(String sagaId, String orderId) {
        var state = new SagaState();
        state.sagaId = sagaId;
        state.orderId = orderId;
        state.currentStep = SagaStep.PAYMENT_RESERVE;
        state.status = SagaStatus.RUNNING;
        state.createdAt = Instant.now();
        state.updatedAt = Instant.now();
        return state;
    }

    public void advanceTo(SagaStep step) {
        this.currentStep = step;
        this.updatedAt = Instant.now();
    }

    public void markPaymentReserved() { this.paymentReserved = true; }
    public void markInventoryReserved() { this.inventoryReserved = true; }
    public void markPaymentConfirmed() { this.paymentConfirmed = true; }

    public void complete() {
        this.status = SagaStatus.COMPLETED;
        this.updatedAt = Instant.now();
    }

    public void fail(String reason) {
        this.status = SagaStatus.FAILED;
        this.failureReason = reason;
        this.updatedAt = Instant.now();
    }

    public void compensating(String reason) {
        this.status = SagaStatus.COMPENSATING;
        this.failureReason = reason;
        this.updatedAt = Instant.now();
    }

    // Getters
    public String getSagaId() { return sagaId; }
    public String getOrderId() { return orderId; }
    public SagaStep getCurrentStep() { return currentStep; }
    public SagaStatus getStatus() { return status; }
    public boolean isPaymentReserved() { return paymentReserved; }
    public boolean isInventoryReserved() { return inventoryReserved; }
    public boolean isPaymentConfirmed() { return paymentConfirmed; }
    public String getFailureReason() { return failureReason; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }

    public enum SagaStatus {
        RUNNING, COMPENSATING, COMPLETED, FAILED
    }
}
