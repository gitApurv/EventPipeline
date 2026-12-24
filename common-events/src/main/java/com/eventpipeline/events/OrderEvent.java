package com.eventpipeline.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderEvent(
        UUID eventId,
        UUID orderId,
        String customerEmail,
        List<OrderItem> items,
        EventType eventType,
        String reason,
        Instant occurredAt
) {
}
