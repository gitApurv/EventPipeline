package com.eventpipeline.order.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Builder;

@Builder
public record OrderItemRequest(
        @NotBlank(message = "productId must not be blank")
        String productId,

        @Min(value = 1, message = "quantity must be at least 1")
        int quantity
) {
}
