package com.eventpipeline.order.publisher;

import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.order.entities.OutboxEvent;
import com.eventpipeline.order.entities.OutboxStatus;
import com.eventpipeline.order.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private static final long SEND_TIMEOUT_SECONDS = 5;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final JsonMapper jsonMapper;

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:1500}")
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents =
                outboxEventRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.NEW);

        for (OutboxEvent outboxEvent : pendingEvents) {
            String key = outboxEvent.getAggregateId().toString();
            String eventId = outboxEvent.getId().toString();

            try (MDC.MDCCloseable ignoredOrder = MDC.putCloseable("orderId", key);
                 MDC.MDCCloseable ignoredEvent = MDC.putCloseable("eventId", eventId)) {
                OrderEvent event = jsonMapper.readValue(outboxEvent.getPayload(), OrderEvent.class);

                kafkaTemplate.send(outboxEvent.getTopic(), key, event)
                        .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                outboxEvent.setStatus(OutboxStatus.SENT);
                outboxEventRepository.save(outboxEvent);

                log.info("Published outbox event type={} topic={}",
                        outboxEvent.getEventType(), outboxEvent.getTopic());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.error("Interrupted while publishing outbox event topic={}",
                        outboxEvent.getTopic(), ex);
                break;
            } catch (Exception ex) {
                log.error("Failed to publish outbox event topic={}",
                        outboxEvent.getTopic(), ex);
            }
        }
    }
}
