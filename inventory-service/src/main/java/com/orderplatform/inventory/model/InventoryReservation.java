package com.orderplatform.inventory.model;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inventory_reservations", indexes = {
    @Index(name = "idx_reservation_saga", columnList = "sagaId")
})
public class InventoryReservation {

    @Id
    @Column(length = 36)
    private String id;

    @Column(nullable = false, length = 36)
    private String sagaId;

    @Column(nullable = false, length = 36)
    private String orderId;

    @Column(nullable = false)
    private String productId;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    protected InventoryReservation() {}

    public static InventoryReservation create(String sagaId, String orderId, String productId, int quantity) {
        var reservation = new InventoryReservation();
        reservation.id = UUID.randomUUID().toString();
        reservation.sagaId = sagaId;
        reservation.orderId = orderId;
        reservation.productId = productId;
        reservation.quantity = quantity;
        reservation.status = ReservationStatus.RESERVED;
        reservation.createdAt = Instant.now();
        return reservation;
    }

    public void release() { this.status = ReservationStatus.RELEASED; }
    public void confirm() { this.status = ReservationStatus.CONFIRMED; }

    public String getId() { return id; }
    public String getSagaId() { return sagaId; }
    public String getOrderId() { return orderId; }
    public String getProductId() { return productId; }
    public int getQuantity() { return quantity; }
    public ReservationStatus getStatus() { return status; }

    public enum ReservationStatus {
        RESERVED, RELEASED, CONFIRMED
    }
}
