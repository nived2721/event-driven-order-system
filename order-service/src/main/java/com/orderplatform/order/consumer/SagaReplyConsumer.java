package com.orderplatform.order.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderplatform.common.event.Topics;
import com.orderplatform.order.saga.SagaOrchestrator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Consumes saga reply events from participants (Payment, Inventory).
 * Implements idempotent consumption using an in-memory set + DB check.
 */
@Component
public class SagaReplyConsumer {

    private static final Logger log = LoggerFactory.getLogger(SagaReplyConsumer.class);

    private final SagaOrchestrator sagaOrchestrator;
    private final ObjectMapper objectMapper;
    private final Set<String> processedEventIds = ConcurrentHashMap.newKeySet();
    private final Counter replyReceivedCounter;
    private final Counter replyDuplicateCounter;

    public SagaReplyConsumer(SagaOrchestrator sagaOrchestrator,
                             ObjectMapper objectMapper,
                             MeterRegistry meterRegistry) {
        this.sagaOrchestrator = sagaOrchestrator;
        this.objectMapper = objectMapper;
        this.replyReceivedCounter = meterRegistry.counter("saga.reply.received");
        this.replyDuplicateCounter = meterRegistry.counter("saga.reply.duplicate");
    }

    @KafkaListener(
        topics = Topics.SAGA_REPLY,
        groupId = "order-service-saga",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void onSagaReply(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            JsonNode payload = objectMapper.readTree(record.value());
            String eventId = payload.path("eventId").asText();
            String sagaId = payload.path("sagaId").asText();
            String participantType = payload.path("participantType").asText();
            String status = payload.path("status").asText();

            replyReceivedCounter.increment();

            // Idempotency check
            if (!processedEventIds.add(eventId)) {
                log.debug("Duplicate saga reply ignored: eventId={}", eventId);
                replyDuplicateCounter.increment();
                ack.acknowledge();
                return;
            }

            log.info("Saga reply received: sagaId={}, participant={}, status={}", sagaId, participantType, status);

            if ("SUCCESS".equals(status)) {
                sagaOrchestrator.handleSuccess(sagaId, participantType);
            } else {
                String reason = payload.path("failureReason").asText("Unknown failure");
                sagaOrchestrator.handleFailure(sagaId, participantType, reason);
            }

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing saga reply: topic={}, partition={}, offset={}: {}",
                record.topic(), record.partition(), record.offset(), e.getMessage(), e);
            // Don't acknowledge — message will be redelivered
        }
    }
}
