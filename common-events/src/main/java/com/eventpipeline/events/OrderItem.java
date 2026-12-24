package com.eventpipeline.events;

public record OrderItem(
        String productId,
        int quantity
) {
}
