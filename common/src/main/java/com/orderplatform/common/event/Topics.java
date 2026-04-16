package com.orderplatform.common.event;

/**
 * Kafka topic constants shared across all services.
 */
public final class Topics {
    public static final String ORDERS = "orders";
    public static final String PAYMENTS = "payments";
    public static final String PAYMENTS_ROLLBACK = "payments.rollback";
    public static final String INVENTORY = "inventory";
    public static final String INVENTORY_ROLLBACK = "inventory.rollback";
    public static final String SAGA_REPLY = "saga.reply";
    public static final String DLQ = "orders.dlq";

    private Topics() {}
}
