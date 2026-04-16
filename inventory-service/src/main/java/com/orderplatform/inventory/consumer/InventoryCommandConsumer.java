package com.orderplatform.inventory.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderplatform.common.event.Topics;
import com.orderplatform.inventory.model.InventoryItem;
import com.orderplatform.inventory.service.InventoryService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class InventoryCommandConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryCommandConsumer.class);

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Set<String> processedEvents = ConcurrentHashMap.newKeySet();

    public InventoryCommandConsumer(InventoryService inventoryService,
                                    KafkaTemplate<String, String> kafkaTemplate,
                                    ObjectMapper objectMapper) {
        this.inventoryService = inventoryService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.INVENTORY, groupId = "inventory-service")
    public void onInventoryCommand(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            JsonNode payload = objectMapper.readTree(record.value());
            String eventId = payload.path("eventId").asText();
            String sagaId = payload.path("sagaId").asText();
            String orderId = payload.path("orderId").asText();

            // Idempotency
            if (!processedEvents.add(eventId)) {
                log.debug("Duplicate inventory event ignored: {}", eventId);
                ack.acknowledge();
                return;
            }

            log.info("Inventory command received: sagaId={}", sagaId);

            String itemsJson = payload.path("items").asText();
            List<Map<String, Object>> items = objectMapper.readValue(
                itemsJson, new TypeReference<>() {});

            try {
                inventoryService.reserveInventory(sagaId, orderId, items);
                publishReply(sagaId, orderId, "SUCCESS", null);
            } catch (InventoryItem.InsufficientStockException e) {
                log.warn("Inventory reservation failed: sagaId={}, reason={}", sagaId, e.getMessage());
                publishReply(sagaId, orderId, "FAILURE", e.getMessage());
            }

            ack.acknowledge();
        } catch (Exception e) {
            log.error("Error processing inventory command: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = Topics.INVENTORY_ROLLBACK, groupId = "inventory-service")
    public void onInventoryRollback(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            JsonNode payload = objectMapper.readTree(record.value());
            String sagaId = payload.path("sagaId").asText();

            log.info("Inventory rollback received: sagaId={}", sagaId);
            inventoryService.releaseInventory(sagaId);
            ack.acknowledge();
        } catch (Exception e) {
            log.error("Error processing inventory rollback: {}", e.getMessage(), e);
        }
    }

    private void publishReply(String sagaId, String orderId, String status, String reason) {
        String reply = String.format(
            "{\"eventId\":\"%s\",\"sagaId\":\"%s\",\"orderId\":\"%s\",\"participantType\":\"INVENTORY\",\"status\":\"%s\",\"failureReason\":\"%s\",\"timestamp\":%d}",
            UUID.randomUUID(), sagaId, orderId, status,
            reason != null ? reason : "", System.currentTimeMillis()
        );
        kafkaTemplate.send(Topics.SAGA_REPLY, sagaId, reply);
        log.info("Published saga reply: sagaId={}, participant=INVENTORY, status={}", sagaId, status);
    }
}
