package com.eventpipeline.inventory.service;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.events.OrderItem;
import com.eventpipeline.inventory.repository.InventoryRepository;
import com.eventpipeline.inventory.repository.ProcessedEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryReservationService {

    private static final String REASON_INSUFFICIENT_STOCK = "INSUFFICIENT_STOCK";

    private final InventoryRepository inventoryRepository;
    private final ProcessedEventRepository processedEventRepository;

    @Transactional
    public OrderEvent reserveStock(OrderEvent orderEvent) {
        UUID incomingEventId = orderEvent.eventId();
        Instant now = Instant.now();

        int inserted = processedEventRepository.tryInsert(incomingEventId, now);
        if (inserted == 0) {
            log.info("Skipping duplicate event id={} orderId={}", incomingEventId, orderEvent.orderId());
            return null;
        }

        Map<String, Integer> requestedByProduct = aggregateRequestedQuantities(orderEvent.items());
        if (requestedByProduct.isEmpty()) {
            return buildResultEvent(orderEvent, EventType.INVENTORY_FAILED, REASON_INSUFFICIENT_STOCK, now);
        }

        List<Map.Entry<String, Integer>> decrementedItems = new ArrayList<>();
        for (Map.Entry<String, Integer> entry : requestedByProduct.entrySet()) {
            String productId = entry.getKey();
            int qty = entry.getValue();

            int rowsUpdated = inventoryRepository.decrementStock(productId, qty);
            if (rowsUpdated == 0) {
                rollbackDecrements(decrementedItems);
                log.warn("Insufficient stock for orderId={} productId={} requested={}",
                        orderEvent.orderId(), productId, qty);
                return buildResultEvent(orderEvent, EventType.INVENTORY_FAILED, REASON_INSUFFICIENT_STOCK, now);
            }
            decrementedItems.add(entry);
        }

        log.info("Reserved inventory for orderId={} items={}", orderEvent.orderId(), requestedByProduct);
        return buildResultEvent(orderEvent, EventType.INVENTORY_RESERVED, null, now);
    }

    private void rollbackDecrements(List<Map.Entry<String, Integer>> decrementedItems) {
        for (Map.Entry<String, Integer> entry : decrementedItems) {
            inventoryRepository.incrementStock(entry.getKey(), entry.getValue());
        }
    }

    private Map<String, Integer> aggregateRequestedQuantities(List<OrderItem> items) {
        Map<String, Integer> totals = new TreeMap<>();
        if (items == null) {
            return totals;
        }
        for (OrderItem item : items) {
            totals.merge(item.productId(), item.quantity(), Integer::sum);
        }
        return totals;
    }

    private OrderEvent buildResultEvent(OrderEvent orderEvent, EventType eventType, String reason, Instant now) {
        return new OrderEvent(
                UUID.randomUUID(),
                orderEvent.orderId(),
                orderEvent.customerEmail(),
                orderEvent.items(),
                eventType,
                reason,
                now
        );
    }
}
