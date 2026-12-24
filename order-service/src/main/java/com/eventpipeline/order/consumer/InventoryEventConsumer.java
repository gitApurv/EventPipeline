package com.eventpipeline.order.consumer;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventConsumer {

    private final OrderService orderService;

    @KafkaListener(topics = "${app.kafka.topics.inventory-events}", groupId = "order-service")
    public void onInventoryEvent(OrderEvent event) {
        EventType eventType = event.eventType();
        if (eventType != EventType.INVENTORY_RESERVED && eventType != EventType.INVENTORY_FAILED) {
            log.debug("Ignoring event with type={}", eventType);
            return;
        }

        log.info("Received {} event", eventType);
        orderService.handleInventoryEvent(event);
    }
}
