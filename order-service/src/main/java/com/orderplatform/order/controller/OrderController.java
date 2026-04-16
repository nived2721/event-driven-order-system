package com.orderplatform.order.controller;

import com.orderplatform.common.dto.CreateOrderRequest;
import com.orderplatform.common.dto.OrderResponse;
import com.orderplatform.order.model.SagaState;
import com.orderplatform.order.repository.SagaStateRepository;
import com.orderplatform.order.service.OrderService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orderService;
    private final SagaStateRepository sagaStateRepository;

    public OrderController(OrderService orderService, SagaStateRepository sagaStateRepository) {
        this.orderService = orderService;
        this.sagaStateRepository = sagaStateRepository;
    }

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @RequestBody CreateOrderRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            idempotencyKey = UUID.randomUUID().toString();
        }

        OrderResponse response = orderService.createOrder(request, idempotencyKey);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable String orderId) {
        return ResponseEntity.ok(orderService.getOrder(orderId));
    }

    @GetMapping("/{orderId}/saga")
    public ResponseEntity<Map<String, Object>> getSagaStatus(@PathVariable String orderId) {
        SagaState saga = sagaStateRepository.findByOrderId(orderId)
            .orElseThrow(() -> new OrderService.OrderNotFoundException("Saga not found for order: " + orderId));

        return ResponseEntity.ok(Map.of(
            "sagaId", saga.getSagaId(),
            "orderId", saga.getOrderId(),
            "currentStep", saga.getCurrentStep().name(),
            "status", saga.getStatus().name(),
            "paymentReserved", saga.isPaymentReserved(),
            "inventoryReserved", saga.isInventoryReserved(),
            "paymentConfirmed", saga.isPaymentConfirmed(),
            "failureReason", saga.getFailureReason() != null ? saga.getFailureReason() : "",
            "createdAt", saga.getCreatedAt().toString(),
            "updatedAt", saga.getUpdatedAt().toString()
        ));
    }

    @ExceptionHandler(OrderService.OrderNotFoundException.class)
    public ResponseEntity<Map<String, String>> handleNotFound(OrderService.OrderNotFoundException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
            .body(Map.of("error", e.getMessage()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException e) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
            .body(Map.of("error", e.getMessage()));
    }
}
