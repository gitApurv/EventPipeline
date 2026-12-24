package com.eventpipeline.inventory;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.events.OrderItem;
import com.eventpipeline.inventory.consumer.OrderEventConsumer;
import com.eventpipeline.inventory.entities.InventoryItem;
import com.eventpipeline.inventory.repository.InventoryRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class InventoryConcurrencyIntegrationTest {

    private static final String TEST_PRODUCT_ID = "LIMITED-ITEM-1";

    private static final DockerImageName POSTGRES_IMAGE = DockerImageName.parse("postgres:16-alpine");

    private static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("apache/kafka:latest");

    @Container
    @ServiceConnection
    static final PostgreSQLContainer postgres = new PostgreSQLContainer(POSTGRES_IMAGE);

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(KAFKA_IMAGE);

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private InventoryRepository inventoryRepository;

    @Autowired
    private OrderEventConsumer orderEventConsumer;

    @Value("${app.kafka.topics.inventory-events}")
    private String inventoryEventsTopic;

    @Test
    void shouldAllowOnlyOneOrderWhenTenThreadsRaceForLastItem() throws Exception {
        inventoryRepository.save(InventoryItem.builder()
                .productId(TEST_PRODUCT_ID)
                .availableQty(1)
                .build());

        int threadCount = 10;
        CountDownLatch readyLatch = new CountDownLatch(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        List<Throwable> errors = new CopyOnWriteArrayList<>();

        try (ExecutorService executor = Executors.newFixedThreadPool(threadCount)) {
            for (int i = 0; i < threadCount; i++) {
                final int index = i;
                executor.submit(() -> {
                    OrderEvent event = new OrderEvent(
                            UUID.randomUUID(),
                            UUID.randomUUID(),
                            "buyer" + index + "@example.com",
                            List.of(new OrderItem(TEST_PRODUCT_ID, 1)),
                            EventType.ORDER_CREATED,
                            null,
                            Instant.now()
                    );
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        orderEventConsumer.onOrderEvent(event);
                    } catch (Throwable ex) {
                        errors.add(ex);
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();
            startLatch.countDown();
            assertThat(doneLatch.await(30, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(errors).isEmpty();

        List<OrderEvent> publishedEvents = consumeInventoryEvents(threadCount, Duration.ofSeconds(20));
        assertThat(publishedEvents).hasSize(threadCount);

        long reservedCount = publishedEvents.stream()
                .filter(e -> e.eventType() == EventType.INVENTORY_RESERVED)
                .count();
        long failedCount = publishedEvents.stream()
                .filter(e -> e.eventType() == EventType.INVENTORY_FAILED)
                .count();

        assertThat(reservedCount).isEqualTo(1);
        assertThat(failedCount).isEqualTo(9);
        assertThat(publishedEvents)
                .filteredOn(e -> e.eventType() == EventType.INVENTORY_FAILED)
                .allSatisfy(e -> assertThat(e.reason()).isEqualTo("INSUFFICIENT_STOCK"));

        InventoryItem updatedItem = inventoryRepository.findById(TEST_PRODUCT_ID).orElseThrow();
        assertThat(updatedItem.getAvailableQty()).isZero();
    }

    private List<OrderEvent> consumeInventoryEvents(int expectedCount, Duration timeout) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "inventory-concurrency-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class,
                JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.eventpipeline.events"
        );

        List<OrderEvent> received = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();

        try (KafkaConsumer<String, OrderEvent> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(inventoryEventsTopic));
            while (received.size() < expectedCount && System.nanoTime() < deadline) {
                ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, OrderEvent> record : records) {
                    received.add(record.value());
                }
            }
        }

        return received;
    }
}
