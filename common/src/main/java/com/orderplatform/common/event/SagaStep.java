package com.orderplatform.common.event;

public enum SagaStep {
    PAYMENT_RESERVE,
    INVENTORY_RESERVE,
    PAYMENT_CONFIRM,
    COMPLETED;

    public SagaStep next() {
        return switch (this) {
            case PAYMENT_RESERVE -> INVENTORY_RESERVE;
            case INVENTORY_RESERVE -> PAYMENT_CONFIRM;
            case PAYMENT_CONFIRM -> COMPLETED;
            case COMPLETED -> COMPLETED;
        };
    }
}
