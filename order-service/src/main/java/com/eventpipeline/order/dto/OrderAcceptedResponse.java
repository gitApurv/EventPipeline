package com.eventpipeline.order.dto;

import com.eventpipeline.order.entities.OrderStatus;
import lombok.Builder;

import java.util.UUID;

@Builder
public record OrderAcceptedResponse(
        UUID orderId,
        OrderStatus status
) {
}
