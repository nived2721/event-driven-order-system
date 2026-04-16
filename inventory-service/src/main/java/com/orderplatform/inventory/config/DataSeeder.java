package com.orderplatform.inventory.config;

import com.orderplatform.inventory.model.InventoryItem;
import com.orderplatform.inventory.repository.InventoryItemRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.UUID;

@Configuration
public class DataSeeder {

    private static final Logger log = LoggerFactory.getLogger(DataSeeder.class);

    @Bean
    CommandLineRunner seedInventory(InventoryItemRepository repository) {
        return args -> {
            if (repository.count() > 0) {
                log.info("Inventory already seeded, skipping");
                return;
            }

            repository.save(new InventoryItem(UUID.randomUUID().toString(), "prod-001", "Wireless Keyboard", 100));
            repository.save(new InventoryItem(UUID.randomUUID().toString(), "prod-002", "USB-C Monitor", 50));
            repository.save(new InventoryItem(UUID.randomUUID().toString(), "prod-003", "Mechanical Mouse", 200));
            repository.save(new InventoryItem(UUID.randomUUID().toString(), "prod-004", "Standing Desk", 25));
            repository.save(new InventoryItem(UUID.randomUUID().toString(), "prod-005", "Noise-Cancelling Headphones", 75));

            log.info("Seeded 5 inventory items");
        };
    }
}
