package com.orderplatform.order.model;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "orders", indexes = {
    @Index(name = "idx_orders_customer", columnList = "customerId"),
    @Index(name = "idx_orders_idempotency", columnList = "idempotencyKey", unique = true),
    @Index(name = "idx_orders_saga", columnList = "sagaId")
})
public class Order {

    @Id
    @Column(length = 36)
    private String id;

    @Column(nullable = false)
    private String customerId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @Column(nullable = false)
    private double totalAmount;

    @Column(nullable = false, unique = true)
    private String idempotencyKey;

    @Column(nullable = false, length = 36)
    private String sagaId;

    @OneToMany(mappedBy = "order", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<OrderItem> items = new ArrayList<>();

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    protected Order() {}

    public static Order create(String customerId, String idempotencyKey, List<OrderItem> items) {
        var order = new Order();
        order.id = UUID.randomUUID().toString();
        order.customerId = customerId;
        order.status = OrderStatus.PENDING;
        order.idempotencyKey = idempotencyKey;
        order.sagaId = UUID.randomUUID().toString();
        order.createdAt = Instant.now();
        order.updatedAt = Instant.now();

        items.forEach(item -> item.setOrder(order));
        order.items = items;
        order.totalAmount = items.stream()
            .mapToDouble(i -> i.getPrice() * i.getQuantity())
            .sum();

        return order;
    }

    public void complete() {
        this.status = OrderStatus.COMPLETED;
        this.updatedAt = Instant.now();
    }

    public void fail(String reason) {
        this.status = OrderStatus.FAILED;
        this.updatedAt = Instant.now();
    }

    public void cancel() {
        this.status = OrderStatus.CANCELLED;
        this.updatedAt = Instant.now();
    }

    // Getters
    public String getId() { return id; }
    public String getCustomerId() { return customerId; }
    public OrderStatus getStatus() { return status; }
    public double getTotalAmount() { return totalAmount; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public String getSagaId() { return sagaId; }
    public List<OrderItem> getItems() { return items; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
