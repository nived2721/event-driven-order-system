package com.orderplatform.common.dto;

import java.time.Instant;
import java.util.List;

public record OrderResponse(
    String orderId,
    String customerId,
    String status,
    double totalAmount,
    List<OrderItemDto> items,
    String sagaId,
    Instant createdAt
) {}
