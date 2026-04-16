package com.orderplatform.order.model;

public enum OrderStatus {
    PENDING,
    PAYMENT_RESERVED,
    INVENTORY_RESERVED,
    COMPLETED,
    FAILED,
    CANCELLED
}
