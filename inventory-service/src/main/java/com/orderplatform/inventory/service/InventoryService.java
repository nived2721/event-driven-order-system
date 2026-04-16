package com.orderplatform.inventory.service;

import com.orderplatform.inventory.model.InventoryItem;
import com.orderplatform.inventory.model.InventoryReservation;
import com.orderplatform.inventory.repository.InventoryItemRepository;
import com.orderplatform.inventory.repository.InventoryReservationRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final InventoryItemRepository itemRepository;
    private final InventoryReservationRepository reservationRepository;
    private final Counter reservedCounter;
    private final Counter releasedCounter;
    private final Counter insufficientStockCounter;

    public InventoryService(InventoryItemRepository itemRepository,
                            InventoryReservationRepository reservationRepository,
                            MeterRegistry meterRegistry) {
        this.itemRepository = itemRepository;
        this.reservationRepository = reservationRepository;
        this.reservedCounter = meterRegistry.counter("inventory.reserved");
        this.releasedCounter = meterRegistry.counter("inventory.released");
        this.insufficientStockCounter = meterRegistry.counter("inventory.insufficient_stock");
    }

    /**
     * Reserves inventory for all items in an order.
     * Uses optimistic locking on InventoryItem to handle concurrent reservations.
     * If any item cannot be reserved, the entire reservation fails atomically.
     */
    @Transactional
    public void reserveInventory(String sagaId, String orderId, List<Map<String, Object>> items) {
        // Idempotency: check if already reserved for this saga
        List<InventoryReservation> existing = reservationRepository.findBySagaId(sagaId);
        if (!existing.isEmpty()) {
            log.info("Inventory already reserved for saga={}", sagaId);
            return;
        }

        // Reserve each item — fail atomically if any item is insufficient
        for (Map<String, Object> item : items) {
            String productId = (String) item.get("productId");
            int quantity = ((Number) item.get("quantity")).intValue();

            InventoryItem inventoryItem = itemRepository.findByProductId(productId)
                .orElseThrow(() -> {
                    insufficientStockCounter.increment();
                    return new InventoryItem.InsufficientStockException(
                        "Product not found: " + productId);
                });

            if (!inventoryItem.canReserve(quantity)) {
                insufficientStockCounter.increment();
                throw new InventoryItem.InsufficientStockException(
                    "Insufficient stock for " + productId + ": requested=" + quantity +
                    ", available=" + (inventoryItem.getAvailableQuantity() - inventoryItem.getReservedQuantity()));
            }

            inventoryItem.reserve(quantity);
            itemRepository.save(inventoryItem);

            InventoryReservation reservation = InventoryReservation.create(sagaId, orderId, productId, quantity);
            reservationRepository.save(reservation);

            log.info("Inventory reserved: product={}, quantity={}, sagaId={}", productId, quantity, sagaId);
        }

        reservedCounter.increment();
    }

    /**
     * Releases all inventory reservations for a saga (compensating action).
     */
    @Transactional
    public void releaseInventory(String sagaId) {
        List<InventoryReservation> reservations = reservationRepository.findBySagaId(sagaId);

        if (reservations.isEmpty()) {
            log.warn("No inventory reservations to release for saga={}", sagaId);
            return;
        }

        for (InventoryReservation reservation : reservations) {
            if (reservation.getStatus() == InventoryReservation.ReservationStatus.RESERVED) {
                InventoryItem item = itemRepository.findByProductId(reservation.getProductId())
                    .orElse(null);

                if (item != null) {
                    item.releaseReservation(reservation.getQuantity());
                    itemRepository.save(item);
                }

                reservation.release();
                reservationRepository.save(reservation);

                log.info("Inventory released: product={}, quantity={}, sagaId={}",
                    reservation.getProductId(), reservation.getQuantity(), sagaId);
            }
        }

        releasedCounter.increment();
    }
}
