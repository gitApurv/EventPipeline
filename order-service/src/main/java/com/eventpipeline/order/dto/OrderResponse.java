package com.eventpipeline.order.dto;

import com.eventpipeline.order.entities.Order;
import com.eventpipeline.order.entities.OrderStatus;
import lombok.Builder;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Builder
public record OrderResponse(
        UUID id,
        List<OrderItemResponse> items,
        String customerEmail,
        OrderStatus status,
        Instant createdAt
) {
    public static OrderResponse from(Order order) {
        List<OrderItemResponse> itemResponses = order.getItems().stream()
                .map(OrderItemResponse::from)
                .toList();

        return OrderResponse.builder()
                .id(order.getId())
                .items(itemResponses)
                .customerEmail(order.getCustomerEmail())
                .status(order.getStatus())
                .createdAt(order.getCreatedAt())
                .build();
    }
}
