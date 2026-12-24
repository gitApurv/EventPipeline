package com.eventpipeline.order.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import lombok.Builder;

import java.util.List;

@Builder
public record CreateOrderRequest(
        @NotEmpty(message = "items must not be empty")
        @Valid
        List<OrderItemRequest> items,

        @NotBlank(message = "customerEmail must not be blank")
        @Email(message = "customerEmail must be a valid email address")
        String customerEmail
) {
}
