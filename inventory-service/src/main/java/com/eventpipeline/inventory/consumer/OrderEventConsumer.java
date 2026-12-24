package com.eventpipeline.inventory.consumer;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.inventory.publisher.InventoryEventPublisher;
import com.eventpipeline.inventory.service.InventoryReservationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final InventoryReservationService inventoryReservationService;
    private final InventoryEventPublisher inventoryEventPublisher;

    @KafkaListener(topics = "${app.kafka.topics.order-events}", groupId = "inventory-service")
    public void onOrderEvent(OrderEvent event) {
        if (event.eventType() != EventType.ORDER_CREATED) {
            log.debug("Ignoring event with type={}", event.eventType());
            return;
        }

        log.info("Received ORDER_CREATED event");
        OrderEvent resultEvent = inventoryReservationService.reserveStock(event);
        if (resultEvent == null) {
            return;
        }

        inventoryEventPublisher.publish(resultEvent);
    }
}
