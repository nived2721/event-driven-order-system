package com.orderplatform.order.service;

import com.orderplatform.common.dto.CreateOrderRequest;
import com.orderplatform.common.dto.OrderItemDto;
import com.orderplatform.common.dto.OrderResponse;
import com.orderplatform.order.model.Order;
import com.orderplatform.order.model.OrderItem;
import com.orderplatform.order.repository.OrderRepository;
import com.orderplatform.order.saga.SagaOrchestrator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final SagaOrchestrator sagaOrchestrator;
    private final Counter orderCreatedCounter;
    private final Counter orderDuplicateCounter;

    public OrderService(OrderRepository orderRepository,
                        SagaOrchestrator sagaOrchestrator,
                        MeterRegistry meterRegistry) {
        this.orderRepository = orderRepository;
        this.sagaOrchestrator = sagaOrchestrator;
        this.orderCreatedCounter = meterRegistry.counter("orders.created");
        this.orderDuplicateCounter = meterRegistry.counter("orders.duplicate");
    }

    /**
     * Creates an order with idempotency guarantee.
     * If an order with the same idempotency key exists, returns the existing order.
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request, String idempotencyKey) {
        // Idempotency check
        var existing = orderRepository.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            log.info("Duplicate order detected for idempotencyKey={}", idempotencyKey);
            orderDuplicateCounter.increment();
            return toResponse(existing.get());
        }

        // Validate
        if (request.items() == null || request.items().isEmpty()) {
            throw new IllegalArgumentException("Order must contain at least one item");
        }

        // Create order
        List<OrderItem> items = request.items().stream()
            .map(dto -> new OrderItem(dto.productId(), dto.quantity(), dto.price()))
            .toList();

        Order order = Order.create(request.customerId(), idempotencyKey, items);
        orderRepository.save(order);
        orderCreatedCounter.increment();

        log.info("Order created: id={}, sagaId={}, total={}", order.getId(), order.getSagaId(), order.getTotalAmount());

        // Start saga
        sagaOrchestrator.startSaga(order);

        return toResponse(order);
    }

    public OrderResponse getOrder(String orderId) {
        Order order = orderRepository.findById(orderId)
            .orElseThrow(() -> new OrderNotFoundException("Order not found: " + orderId));
        return toResponse(order);
    }

    private OrderResponse toResponse(Order order) {
        List<OrderItemDto> items = order.getItems().stream()
            .map(i -> new OrderItemDto(i.getProductId(), i.getQuantity(), i.getPrice()))
            .toList();

        return new OrderResponse(
            order.getId(),
            order.getCustomerId(),
            order.getStatus().name(),
            order.getTotalAmount(),
            items,
            order.getSagaId(),
            order.getCreatedAt()
        );
    }

    public static class OrderNotFoundException extends RuntimeException {
        public OrderNotFoundException(String message) { super(message); }
    }
}
