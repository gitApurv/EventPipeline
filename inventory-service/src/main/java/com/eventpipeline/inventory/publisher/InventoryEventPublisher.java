package com.eventpipeline.inventory.publisher;

import com.eventpipeline.events.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventPublisher {

    private static final long SEND_TIMEOUT_SECONDS = 5;

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topics.inventory-events}")
    private String inventoryEventsTopic;

    public void publish(OrderEvent event) {
        String key = event.orderId().toString();
        try {
            kafkaTemplate.send(inventoryEventsTopic, key, event)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            log.info("Published {} event id={} orderId={} topic={}",
                    event.eventType(), event.eventId(), key, inventoryEventsTopic);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while publishing {} event for orderId={}",
                    event.eventType(), key, ex);
        } catch (Exception ex) {
            log.error("Failed to publish {} event for orderId={} topic={}",
                    event.eventType(), key, inventoryEventsTopic, ex);
            throw new IllegalStateException("Failed to publish inventory event for orderId=" + key, ex);
        }
    }
}
