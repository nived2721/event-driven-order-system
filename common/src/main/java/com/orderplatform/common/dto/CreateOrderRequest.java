package com.orderplatform.common.dto;

import java.util.List;

public record CreateOrderRequest(
    String customerId,
    List<OrderItemDto> items
) {}
