package com.eventpipeline.order.dto;

import com.eventpipeline.order.entities.OrderLineItem;
import lombok.Builder;

@Builder
public record OrderItemResponse(
        String productId,
        int quantity
) {
    public static OrderItemResponse from(OrderLineItem item) {
        return OrderItemResponse.builder()
                .productId(item.getProductId())
                .quantity(item.getQuantity())
                .build();
    }
}
