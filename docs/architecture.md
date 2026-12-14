# Architecture

## Components

```mermaid
flowchart TB
    client([Client / Swagger UI]) -->|HTTP| gw

    subgraph edge[Edge]
        gw[api-gateway<br/>Spring Cloud Gateway<br/>correlation id, routing, Swagger aggregation]
        eureka[discovery-server<br/>Eureka]
    end

    subgraph services[Services - one database each]
        order[order-service<br/>REST + saga orchestrator + timeout job]
        inventory[inventory-service<br/>products, stock, reservations]
        payment[payment-service<br/>wallets, fake provider, chaos, refunds]
        notification[notification-service<br/>emails]
    end

    subgraph infra[Infrastructure]
        kafka[[Apache Kafka 4.4<br/>KRaft, single broker]]
        pg[(PostgreSQL 17<br/>orders_db, inventory_db,<br/>payment_db, notification_db)]
        zipkin[(Zipkin)]
        mail[(Mailpit)]
        kui[Kafka UI]
    end

    gw -->|lb://| order & inventory & payment & notification
    gw -. registry .-> eureka
    order & inventory & payment & notification -. register .-> eureka
    order & inventory & payment & notification <-->|outbox relay / listeners| kafka
    order & inventory & payment & notification --- pg
    notification -->|SMTP| mail
    kui --> kafka
    gw & order & inventory & payment & notification -. traces .-> zipkin
```

- **Synchronous traffic** is only client → gateway → service. Services never call each other over HTTP.
- **Asynchronous traffic** goes through Kafka. Every message is written to the sender's `outbox_event` table first and
  published by its outbox relay.
- **messaging-support** is a Spring Boot auto-configuration jar used by the four services. It provides the outbox,
  idempotency guard, retry/DLT policy and dead letter store, Kafka (de)serialization, correlation id propagation,
  trace propagation across the outbox, the Kafka health indicator and the shared ProblemDetail error handler.

## Topics

All topics have 3 partitions and are keyed by `orderId`. Broker auto-creation is off: the saga topics are declared by
every service (`KafkaTopicsConfiguration`), and the retry/DLT topics are created by the retry configuration.

| Topic | Producer | Consumer (group) | Message types |
|---|---|---|---|
| `inventory.commands` | order-service | inventory-service | `ReserveInventoryCommand`, `ReleaseInventoryCommand` |
| `inventory.replies` | inventory-service | order-service | `InventoryReserved`, `InventoryRejected`, `InventoryReleased` |
| `payment.commands` | order-service | payment-service | `ProcessPaymentCommand`, `RefundPaymentCommand` |
| `payment.replies` | payment-service | order-service | `PaymentCompleted`, `PaymentFailed` |
| `order.events` | order-service | notification-service | `OrderConfirmed`, `OrderCancelled` |
| `<topic>-retry-0/1/2` | retry infrastructure | same group as the main topic | same as the main topic |
| `<topic>-dlt` | retry infrastructure | same group (`DeadLetterHandler`) | same as the main topic, or raw bytes |

**Headers** on every message: `message-type` (logical type name, resolved through `MessageTypes`, never a Java class
name), `X-Correlation-Id`, and the W3C `traceparent` added by Kafka observation.

**Producer settings:** `acks=all`, `enable.idempotence=true`. **Consumer settings:** `isolation.level=read_committed`,
`auto.offset.reset=earliest`, `ErrorHandlingDeserializer` around a `JacksonJsonDeserializer` restricted to
`com.orderflow.events`.

## Request path of one order

1. The gateway adds `X-Correlation-Id` (or keeps a valid one from the client) and routes to order-service.
2. order-service stores the order and a `ReserveInventoryCommand` outbox row in one transaction, together with the
   correlation id and the current `traceparent`, and answers `202 Accepted`.
3. The outbox relay locks the row (`FOR UPDATE SKIP LOCKED`), opens a span whose parent is the stored `traceparent`
   and publishes. Kafka observation adds the trace header, so the consumer's span joins the same trace.
4. Each listener restores the correlation id into the MDC, de-duplicates, applies its change and writes its reply to
   its own outbox, all in one transaction.

## Data model

### orders_db

```mermaid
erDiagram
    customer_order ||--|{ order_line : contains
    customer_order ||--|{ order_status_history : "status changes"
    customer_order {
        uuid id PK
        uuid customer_id
        varchar customer_email
        varchar status
        varchar cancel_reason
        varchar compensation_reason
        numeric total
        char currency
        varchar idempotency_key UK
        timestamptz created_at
        timestamptz updated_at
        timestamptz last_event_at
        bigint version
    }
    order_line {
        uuid id PK
        uuid order_id FK
        uuid product_id
        int quantity
        numeric unit_price
    }
    order_status_history {
        uuid id PK
        uuid order_id FK
        varchar from_status
        varchar to_status
        varchar reason
        timestamptz occurred_at
    }
```

### inventory_db

```mermaid
erDiagram
    product ||--o{ reservation_line : "reserved in"
    reservation ||--|{ reservation_line : holds
    product {
        uuid id PK
        varchar sku UK
        varchar name
        numeric price
        int available_quantity "CHECK >= 0"
        int reserved_quantity "CHECK >= 0"
        bigint version
    }
    reservation {
        uuid id PK
        uuid order_id UK
        varchar status "RESERVED or RELEASED"
        timestamptz created_at
        timestamptz released_at
    }
    reservation_line {
        uuid reservation_id PK, FK
        uuid product_id PK, FK
        int quantity
    }
```

### payment_db

```mermaid
erDiagram
    customer_wallet ||--o{ payment : pays
    customer_wallet {
        uuid customer_id PK
        numeric balance "CHECK >= 0"
        bigint version
    }
    payment {
        uuid id PK
        uuid order_id UK
        uuid customer_id
        numeric amount
        char currency
        varchar status "COMPLETED, FAILED, REFUNDED"
        varchar failure_reason
        timestamptz created_at
        timestamptz refunded_at
    }
```

### notification_db

```mermaid
erDiagram
    notification {
        uuid id PK
        uuid order_id
        varchar type "ORDER_CONFIRMED or ORDER_CANCELLED"
        varchar recipient
        varchar subject
        text body
        varchar status "SENT or FAILED"
        timestamptz sent_at
    }
```

### Messaging tables (in every service database)

```mermaid
erDiagram
    outbox_event {
        uuid id PK
        bigint seq "insertion order"
        uuid aggregate_id
        varchar topic
        varchar message_key
        varchar message_type
        text payload
        varchar correlation_id
        varchar traceparent
        timestamptz created_at
        timestamptz published_at
        int attempts
        varchar last_error
    }
    processed_message {
        uuid event_id PK
        varchar consumer PK
        timestamptz processed_at
    }
    dead_letter {
        uuid id PK
        varchar topic
        varchar dlt_topic
        varchar message_key
        varchar message_type
        text payload
        varchar exception_class
        text exception_message
        varchar correlation_id
        timestamptz failed_at
        timestamptz replayed_at
    }
```

## Error handling

| Failure | What happens |
|---|---|
| Invalid HTTP request | 400 ProblemDetail with an `errors` map per field |
| Unknown id | 404 ProblemDetail |
| Illegal state change, duplicate SKU, concurrent update | 409 ProblemDetail |
| Unknown route at the gateway | 404 ProblemDetail (with `X-Correlation-Id`) |
| Kafka down when publishing | outbox rows stay unpublished (`attempts`, `last_error`) and are retried every poll; later rows wait to keep per-order order |
| Listener throws a technical error | retried on `-retry-0/1/2` (1s, 2s, 4s), then `-dlt` → `dead_letter` row |
| Unreadable or invalid message | straight to `-dlt`, stored with its raw payload, not replayable |
| A service is down for minutes | messages wait in Kafka; if the saga timeout passes first the order is cancelled, compensated and, if needed, refunded |
