# Event-Driven Order & Notification Pipeline

A set of three independent Java 25 / Spring Boot 4.2.1 microservices communicating over Apache Kafka (KRaft mode), backed by isolated PostgreSQL 16 databases and Mailpit for local email capture.

## Architecture

```mermaid
flowchart LR
    C["Client"] -->|"POST /api/orders"| OS["order-service (:8081)"]
    OS --> ODB[("order_db")]
    OS -->|"OutboxPublisher: ORDER_CREATED"| OE[["order-events"]]
    OE -->|"group: inventory-service"| IS["inventory-service (:8082)"]
    IS --> IDB[("inventory_db")]
    IS -->|"INVENTORY_RESERVED / INVENTORY_FAILED"| IE[["inventory-events"]]
    IE -->|"group: order-service"| OS
    IE -->|"group: notification-service"| NS["notification-service (:8083)"]
    NS --> NDB[("notification_db")]
    NS -->|"SMTP :1025"| MP["Mailpit (:8025 UI)"]
```

| Service | Port | Database | Role |
| :--- | :--- | :--- | :--- |
| `common-events` | — | — | Lightweight Java 25 library containing `OrderEvent`, `OrderItem`, and `EventType` (no Spring Web/JPA deps) |
| `order-service` | `8081` | `order_db` | REST API, transactional outbox (`outbox_events`), `OutboxPublisher` (1.5s poll), status update consumer |
| `inventory-service` | `8082` | `inventory_db` | Idempotent event consumer (`processed_events`), atomic conditional stock updates with multi-item rollback |
| `notification-service` | `8083` | `notification_db` | Idempotent event consumer (`processed_events`), sends confirmation/cancellation emails via Mailpit |

## Kafka Topics

| Topic | Events | Publisher | Consumer(s) |
| :--- | :--- | :--- | :--- |
| `order-events` | `ORDER_CREATED` | `order-service` | `inventory-service` |
| `inventory-events` | `INVENTORY_RESERVED`, `INVENTORY_FAILED` | `inventory-service` | `order-service`, `notification-service` |
| `order-events-dlt` | Failed `order-events` | `DefaultErrorHandler` | — |
| `inventory-events-dlt` | Failed `inventory-events` | `DefaultErrorHandler` | — |

All listeners share a `DefaultErrorHandler` with `ExponentialBackOff` (`1s`, `2s`, `4s`; 4 total attempts) routing poison messages to `<topic>-dlt`, and `MdcRecordInterceptor` populates SLF4J MDC (`orderId`, `eventId`) automatically.

## Tech Stack

- **Java 25**, **Spring Boot 4.2.1**, **Maven**
- **PostgreSQL 16.16** + **Flyway** (`ddl-auto: validate`)
- **Apache Kafka 4.3.1** (KRaft, persistent `kafka_data` volume & pinned `CLUSTER_ID`)
- **Kafbat Kafka UI v1.5.1** (`http://localhost:8080`)
- **Mailpit v1.35.1** (SMTP `:1025`, Web UI `http://localhost:8025`)
- **Spring Boot Actuator** (`/actuator/health`, `/actuator/metrics`)
- **Testcontainers 2.0.5** (PostgreSQL + Kafka concurrency test)

## Running Locally

### 1. Start Infrastructure
```bash
docker compose up -d
```

`init-db.sql` automatically creates `order_db`, `inventory_db`, and `notification_db` on first start.

### 2. Install `common-events` & Run Services
Make sure `JAVA_HOME` points to JDK 25:

```bash
mvn -f common-events/pom.xml clean install
mvn -f order-service/pom.xml spring-boot:run
mvn -f inventory-service/pom.xml spring-boot:run
mvn -f notification-service/pom.xml spring-boot:run
```

*(Inventory starts seeded via Flyway with `LAPTOP-1: 5`, `MOUSE-1: 1`, `KEYBOARD-1: 10`.)*

### 3. Try the Pipeline

Create an order (`202 Accepted`):
```bash
curl -i -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerEmail": "alice@example.com",
    "items": [
      { "productId": "LAPTOP-1", "quantity": 1 },
      { "productId": "MOUSE-1", "quantity": 1 }
    ]
  }'
```

Check order status:
```bash
curl http://localhost:8081/api/orders/<orderId>
```

Inspect results:
- **Mailpit UI:** http://localhost:8025
- **Kafka UI:** http://localhost:8080
- **Actuator Health:** `http://localhost:8081/actuator/health`, `:8082/actuator/health`, `:8083/actuator/health`

## Integration Test

Runs 10 concurrent threads racing for the last unit of stock against real PostgreSQL + Kafka containers (asserting 1 `INVENTORY_RESERVED` and 9 `INVENTORY_FAILED`):

```bash
mvn -f inventory-service/pom.xml test
```
