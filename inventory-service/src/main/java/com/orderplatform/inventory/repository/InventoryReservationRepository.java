package com.orderplatform.inventory.repository;

import com.orderplatform.inventory.model.InventoryReservation;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface InventoryReservationRepository extends JpaRepository<InventoryReservation, String> {
    List<InventoryReservation> findBySagaId(String sagaId);
}
