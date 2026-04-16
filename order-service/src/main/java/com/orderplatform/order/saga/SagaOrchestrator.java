package com.orderplatform.order.saga;

import com.orderplatform.common.event.SagaStep;
import com.orderplatform.common.event.Topics;
import com.orderplatform.order.model.Order;
import com.orderplatform.order.model.SagaState;
import com.orderplatform.order.repository.OrderRepository;
import com.orderplatform.order.repository.SagaStateRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

/**
 * Saga Orchestrator that coordinates the distributed transaction flow:
 * 1. Reserve Payment → 2. Reserve Inventory → 3. Confirm Payment → 4. Complete Order
 *
 * On failure at any step, compensating actions are triggered in reverse order.
 */
@Component
public class SagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SagaOrchestrator.class);

    private final SagaStateRepository sagaStateRepository;
    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Counter sagaStartedCounter;
    private final Counter sagaCompletedCounter;
    private final Counter sagaFailedCounter;
    private final Timer sagaDurationTimer;

    public SagaOrchestrator(SagaStateRepository sagaStateRepository,
                            OrderRepository orderRepository,
                            KafkaTemplate<String, String> kafkaTemplate,
                            MeterRegistry meterRegistry) {
        this.sagaStateRepository = sagaStateRepository;
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;

        this.sagaStartedCounter = meterRegistry.counter("saga.started");
        this.sagaCompletedCounter = meterRegistry.counter("saga.completed");
        this.sagaFailedCounter = meterRegistry.counter("saga.failed");
        this.sagaDurationTimer = meterRegistry.timer("saga.duration");
    }

    /**
     * Initiates a new saga for the given order.
     * Persists saga state and publishes the first command (reserve payment).
     */
    @Transactional
    public SagaState startSaga(Order order) {
        log.info("Starting saga for order={}, sagaId={}", order.getId(), order.getSagaId());
        sagaStartedCounter.increment();

        SagaState saga = SagaState.initiate(order.getSagaId(), order.getId());
        sagaStateRepository.save(saga);

        // Step 1: Reserve payment
        publishCommand(Topics.PAYMENTS, order.getSagaId(), Map.of(
            "action", "RESERVE",
            "sagaId", order.getSagaId(),
            "orderId", order.getId(),
            "customerId", order.getCustomerId(),
            "amount", String.valueOf(order.getTotalAmount()),
            "eventId", UUID.randomUUID().toString()
        ));

        return saga;
    }

    /**
     * Handles a successful reply from a saga participant.
     * Advances the saga to the next step or completes it.
     */
    @Transactional
    public void handleSuccess(String sagaId, String participantType) {
        SagaState saga = sagaStateRepository.findById(sagaId)
            .orElseThrow(() -> new IllegalStateException("Saga not found: " + sagaId));

        if (saga.getStatus() != SagaState.SagaStatus.RUNNING) {
            log.warn("Ignoring success reply for non-running saga={}, status={}", sagaId, saga.getStatus());
            return;
        }

        Order order = orderRepository.findById(saga.getOrderId())
            .orElseThrow(() -> new IllegalStateException("Order not found: " + saga.getOrderId()));

        switch (saga.getCurrentStep()) {
            case PAYMENT_RESERVE -> {
                log.info("Payment reserved for saga={}", sagaId);
                saga.markPaymentReserved();
                saga.advanceTo(SagaStep.INVENTORY_RESERVE);

                // Step 2: Reserve inventory
                publishCommand(Topics.INVENTORY, sagaId, Map.of(
                    "action", "RESERVE",
                    "sagaId", sagaId,
                    "orderId", order.getId(),
                    "items", serializeItems(order),
                    "eventId", UUID.randomUUID().toString()
                ));
            }
            case INVENTORY_RESERVE -> {
                log.info("Inventory reserved for saga={}", sagaId);
                saga.markInventoryReserved();
                saga.advanceTo(SagaStep.PAYMENT_CONFIRM);

                // Step 3: Confirm payment
                publishCommand(Topics.PAYMENTS, sagaId, Map.of(
                    "action", "CONFIRM",
                    "sagaId", sagaId,
                    "orderId", order.getId(),
                    "amount", String.valueOf(order.getTotalAmount()),
                    "eventId", UUID.randomUUID().toString()
                ));
            }
            case PAYMENT_CONFIRM -> {
                log.info("Payment confirmed for saga={}, completing order", sagaId);
                saga.markPaymentConfirmed();
                saga.advanceTo(SagaStep.COMPLETED);
                saga.complete();
                order.complete();

                orderRepository.save(order);
                sagaCompletedCounter.increment();
                log.info("Saga completed successfully: sagaId={}, orderId={}", sagaId, order.getId());
            }
            default -> log.warn("Unexpected success at step={} for saga={}", saga.getCurrentStep(), sagaId);
        }

        sagaStateRepository.save(saga);
    }

    /**
     * Handles a failure reply from a saga participant.
     * Initiates compensating actions based on what has already been committed.
     */
    @Transactional
    public void handleFailure(String sagaId, String participantType, String reason) {
        SagaState saga = sagaStateRepository.findById(sagaId)
            .orElseThrow(() -> new IllegalStateException("Saga not found: " + sagaId));

        if (saga.getStatus() != SagaState.SagaStatus.RUNNING) {
            log.warn("Ignoring failure reply for non-running saga={}", sagaId);
            return;
        }

        log.warn("Saga failure at step={} for saga={}: {}", saga.getCurrentStep(), sagaId, reason);
        saga.compensating(reason);

        Order order = orderRepository.findById(saga.getOrderId())
            .orElseThrow(() -> new IllegalStateException("Order not found: " + saga.getOrderId()));

        // Compensate in reverse order based on what was committed
        if (saga.isInventoryReserved()) {
            publishCommand(Topics.INVENTORY_ROLLBACK, sagaId, Map.of(
                "action", "ROLLBACK",
                "sagaId", sagaId,
                "orderId", order.getId(),
                "items", serializeItems(order),
                "eventId", UUID.randomUUID().toString()
            ));
        }

        if (saga.isPaymentReserved()) {
            publishCommand(Topics.PAYMENTS_ROLLBACK, sagaId, Map.of(
                "action", "ROLLBACK",
                "sagaId", sagaId,
                "orderId", order.getId(),
                "amount", String.valueOf(order.getTotalAmount()),
                "eventId", UUID.randomUUID().toString()
            ));
        }

        order.fail(reason);
        saga.fail(reason);

        orderRepository.save(order);
        sagaStateRepository.save(saga);
        sagaFailedCounter.increment();

        log.info("Saga failed and compensated: sagaId={}, orderId={}, reason={}", sagaId, order.getId(), reason);
    }

    private void publishCommand(String topic, String key, Map<String, String> payload) {
        try {
            String json = serializeToJson(payload);
            kafkaTemplate.send(topic, key, json)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish to topic={}, key={}: {}", topic, key, ex.getMessage());
                    } else {
                        log.debug("Published to topic={}, partition={}, offset={}",
                            topic, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    }
                });
        } catch (Exception e) {
            log.error("Error publishing command to {}: {}", topic, e.getMessage(), e);
            throw new RuntimeException("Failed to publish saga command", e);
        }
    }

    private String serializeItems(Order order) {
        StringBuilder sb = new StringBuilder("[");
        var items = order.getItems();
        for (int i = 0; i < items.size(); i++) {
            var item = items.get(i);
            sb.append(String.format("{\"productId\":\"%s\",\"quantity\":%d,\"price\":%.2f}",
                item.getProductId(), item.getQuantity(), item.getPrice()));
            if (i < items.size() - 1) sb.append(",");
        }
        sb.append("]");
        return sb.toString();
    }

    private String serializeToJson(Map<String, String> map) {
        StringBuilder sb = new StringBuilder("{");
        var entries = map.entrySet().stream().toList();
        for (int i = 0; i < entries.size(); i++) {
            var entry = entries.get(i);
            sb.append(String.format("\"%s\":\"%s\"", entry.getKey(), entry.getValue()));
            if (i < entries.size() - 1) sb.append(",");
        }
        sb.append("}");
        return sb.toString();
    }
}
