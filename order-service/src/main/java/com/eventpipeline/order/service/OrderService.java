package com.eventpipeline.order.service;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.events.OrderItem;
import com.eventpipeline.order.dto.CreateOrderRequest;
import com.eventpipeline.order.dto.OrderAcceptedResponse;
import com.eventpipeline.order.dto.OrderItemRequest;
import com.eventpipeline.order.dto.OrderResponse;
import com.eventpipeline.order.entities.Order;
import com.eventpipeline.order.entities.OrderStatus;
import com.eventpipeline.order.entities.OutboxEvent;
import com.eventpipeline.order.entities.OutboxStatus;
import com.eventpipeline.order.repository.OrderRepository;
import com.eventpipeline.order.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final JsonMapper jsonMapper;

    @Value("${app.kafka.topics.order-events}")
    private String orderEventsTopic;

    @Transactional
    public OrderAcceptedResponse createOrder(CreateOrderRequest request) {
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        Instant now = Instant.now();

        try (MDC.MDCCloseable ignoredOrder = MDC.putCloseable("orderId", orderId.toString());
             MDC.MDCCloseable ignoredEvent = MDC.putCloseable("eventId", eventId.toString())) {
            Order order = Order.builder()
                    .id(orderId)
                    .customerEmail(request.customerEmail())
                    .status(OrderStatus.PENDING)
                    .createdAt(now)
                    .build();
            for (OrderItemRequest item : request.items()) {
                order.addItem(UUID.randomUUID(), item.productId(), item.quantity());
            }
            orderRepository.save(order);

            List<OrderItem> eventItems = request.items().stream()
                    .map(item -> new OrderItem(item.productId(), item.quantity()))
                    .toList();

            OrderEvent event = new OrderEvent(
                    eventId,
                    orderId,
                    request.customerEmail(),
                    eventItems,
                    EventType.ORDER_CREATED,
                    null,
                    now
            );

            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .id(eventId)
                    .aggregateId(orderId)
                    .topic(orderEventsTopic)
                    .eventType(EventType.ORDER_CREATED.name())
                    .payload(jsonMapper.writeValueAsString(event))
                    .status(OutboxStatus.NEW)
                    .createdAt(now)
                    .build();
            outboxEventRepository.save(outboxEvent);

            log.info("Created order with {} item(s) and queued ORDER_CREATED outbox event", eventItems.size());

            return OrderAcceptedResponse.builder()
                    .orderId(order.getId())
                    .status(order.getStatus())
                    .build();
        }
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return OrderResponse.from(order);
    }

    @Transactional
    public void handleInventoryEvent(OrderEvent event) {
        OrderStatus targetStatus = switch (event.eventType()) {
            case INVENTORY_RESERVED -> OrderStatus.CONFIRMED;
            case INVENTORY_FAILED -> OrderStatus.CANCELLED;
            default -> null;
        };

        if (targetStatus == null) {
            log.debug("Ignoring event id={} with type={}", event.eventId(), event.eventType());
            return;
        }

        UUID orderId = event.orderId();
        int rowsUpdated = orderRepository.updateStatusIfPending(orderId, targetStatus.name());
        if (rowsUpdated == 1) {
            log.info("Updated orderId={} status to {} (eventId={}, reason={})",
                    orderId, targetStatus, event.eventId(), event.reason());
            return;
        }

        boolean exists = orderRepository.existsById(orderId);
        if (!exists) {
            log.warn("Received {} for unknown orderId={} (eventId={})",
                    event.eventType(), orderId, event.eventId());
        } else {
            log.info("Skipping {} for orderId={} because order is no longer PENDING (eventId={})",
                    event.eventType(), orderId, event.eventId());
        }
    }
}
