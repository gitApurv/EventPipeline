package com.eventpipeline.notification.consumer;

import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventConsumer {

    private final NotificationService notificationService;

    @KafkaListener(topics = "${app.kafka.topics.inventory-events}", groupId = "notification-service")
    public void onInventoryEvent(OrderEvent event) {
        log.info("Received {} event", event.eventType());
        notificationService.handleInventoryEvent(event);
    }
}
