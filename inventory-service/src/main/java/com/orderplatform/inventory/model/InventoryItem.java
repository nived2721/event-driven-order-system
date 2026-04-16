package com.orderplatform.inventory.model;

import jakarta.persistence.*;

@Entity
@Table(name = "inventory_items", indexes = {
    @Index(name = "idx_inventory_product", columnList = "productId", unique = true)
})
public class InventoryItem {

    @Id
    @Column(length = 36)
    private String id;

    @Column(nullable = false, unique = true)
    private String productId;

    @Column(nullable = false)
    private String productName;

    @Column(nullable = false)
    private int availableQuantity;

    @Column(nullable = false)
    private int reservedQuantity;

    @Version
    private int version; // Optimistic locking for concurrent reservations

    protected InventoryItem() {}

    public InventoryItem(String id, String productId, String productName, int availableQuantity) {
        this.id = id;
        this.productId = productId;
        this.productName = productName;
        this.availableQuantity = availableQuantity;
        this.reservedQuantity = 0;
    }

    public boolean canReserve(int quantity) {
        return (availableQuantity - reservedQuantity) >= quantity;
    }

    public void reserve(int quantity) {
        if (!canReserve(quantity)) {
            throw new InsufficientStockException(
                "Insufficient stock for product " + productId + ": requested=" + quantity +
                ", available=" + (availableQuantity - reservedQuantity));
        }
        this.reservedQuantity += quantity;
    }

    public void releaseReservation(int quantity) {
        this.reservedQuantity = Math.max(0, this.reservedQuantity - quantity);
    }

    public void confirmReservation(int quantity) {
        this.availableQuantity -= quantity;
        this.reservedQuantity -= quantity;
    }

    public String getId() { return id; }
    public String getProductId() { return productId; }
    public String getProductName() { return productName; }
    public int getAvailableQuantity() { return availableQuantity; }
    public int getReservedQuantity() { return reservedQuantity; }

    public static class InsufficientStockException extends RuntimeException {
        public InsufficientStockException(String message) { super(message); }
    }
}
