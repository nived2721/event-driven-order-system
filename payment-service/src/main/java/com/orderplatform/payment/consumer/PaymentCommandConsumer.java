package com.orderplatform.payment.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderplatform.common.event.Topics;
import com.orderplatform.payment.service.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class PaymentCommandConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentCommandConsumer.class);

    private final PaymentService paymentService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Set<String> processedEvents = ConcurrentHashMap.newKeySet();

    public PaymentCommandConsumer(PaymentService paymentService,
                                  KafkaTemplate<String, String> kafkaTemplate,
                                  ObjectMapper objectMapper) {
        this.paymentService = paymentService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.PAYMENTS, groupId = "payment-service")
    public void onPaymentCommand(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            JsonNode payload = objectMapper.readTree(record.value());
            String eventId = payload.path("eventId").asText();
            String action = payload.path("action").asText();
            String sagaId = payload.path("sagaId").asText();

            // Idempotency
            if (!processedEvents.add(eventId)) {
                log.debug("Duplicate payment event ignored: {}", eventId);
                ack.acknowledge();
                return;
            }

            log.info("Payment command received: action={}, sagaId={}", action, sagaId);

            switch (action) {
                case "RESERVE" -> handleReserve(payload, sagaId);
                case "CONFIRM" -> handleConfirm(payload, sagaId);
                default -> log.warn("Unknown payment action: {}", action);
            }

            ack.acknowledge();
        } catch (Exception e) {
            log.error("Error processing payment command: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = Topics.PAYMENTS_ROLLBACK, groupId = "payment-service")
    public void onPaymentRollback(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            JsonNode payload = objectMapper.readTree(record.value());
            String sagaId = payload.path("sagaId").asText();

            log.info("Payment rollback received: sagaId={}", sagaId);
            paymentService.rollbackPayment(sagaId);
            ack.acknowledge();
        } catch (Exception e) {
            log.error("Error processing payment rollback: {}", e.getMessage(), e);
        }
    }

    private void handleReserve(JsonNode payload, String sagaId) {
        String orderId = payload.path("orderId").asText();
        String customerId = payload.path("customerId").asText();
        double amount = payload.path("amount").asDouble();

        try {
            paymentService.reservePayment(orderId, sagaId, customerId, amount);
            publishReply(sagaId, orderId, "PAYMENT", "SUCCESS", null);
        } catch (PaymentService.PaymentRejectedException e) {
            publishReply(sagaId, orderId, "PAYMENT", "FAILURE", e.getMessage());
        }
    }

    private void handleConfirm(JsonNode payload, String sagaId) {
        String orderId = payload.path("orderId").asText();

        try {
            paymentService.confirmPayment(sagaId);
            publishReply(sagaId, orderId, "PAYMENT", "SUCCESS", null);
        } catch (Exception e) {
            publishReply(sagaId, orderId, "PAYMENT", "FAILURE", e.getMessage());
        }
    }

    private void publishReply(String sagaId, String orderId, String participant, String status, String reason) {
        String reply = String.format(
            "{\"eventId\":\"%s\",\"sagaId\":\"%s\",\"orderId\":\"%s\",\"participantType\":\"%s\",\"status\":\"%s\",\"failureReason\":\"%s\",\"timestamp\":%d}",
            UUID.randomUUID(), sagaId, orderId, participant, status,
            reason != null ? reason : "", System.currentTimeMillis()
        );
        kafkaTemplate.send(Topics.SAGA_REPLY, sagaId, reply);
        log.info("Published saga reply: sagaId={}, participant={}, status={}", sagaId, participant, status);
    }
}
