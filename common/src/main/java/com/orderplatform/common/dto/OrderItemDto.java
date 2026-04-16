package com.orderplatform.common.dto;

public record OrderItemDto(
    String productId,
    int quantity,
    double price
) {}
