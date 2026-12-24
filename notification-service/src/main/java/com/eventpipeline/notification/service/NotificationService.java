package com.eventpipeline.notification.service;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.notification.repository.ProcessedEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final ProcessedEventRepository processedEventRepository;
    private final NotificationEmailService notificationEmailService;

    @Transactional
    public void handleInventoryEvent(OrderEvent event) {
        EventType eventType = event.eventType();
        if (eventType != EventType.INVENTORY_RESERVED && eventType != EventType.INVENTORY_FAILED) {
            log.debug("Ignoring event id={} with type={}", event.eventId(), eventType);
            return;
        }

        UUID eventId = event.eventId();
        int inserted = processedEventRepository.tryInsert(eventId, Instant.now());
        if (inserted == 0) {
            log.info("Skipping duplicate event id={} orderId={}", eventId, event.orderId());
            return;
        }

        notificationEmailService.sendOrderNotification(event);
    }
}
