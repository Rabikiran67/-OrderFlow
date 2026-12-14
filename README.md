# OrderFlow

**Event-driven order processing with Spring Boot, Kafka and the Saga pattern**

[![CI](https://github.com/Rabikiran67/-OrderFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/Rabikiran67/-OrderFlow/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-orange)
![Spring Boot 4.2](https://img.shields.io/badge/Spring%20Boot-4.2-6DB33F)
![Kafka 4.4](https://img.shields.io/badge/Apache%20Kafka-4.4%20KRaft-231F20)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

OrderFlow is a small e-commerce backend made of Spring Boot microservices that talk through **Apache Kafka** instead of
direct HTTP calls. An order moves through stock reservation and payment as an **orchestrated Saga**. When a step fails,
the earlier steps are **compensated** automatically, so the system never keeps "stock reserved but order failed" or
"money taken but no stock".

## Demo

One order traced across all services in Zipkin: HTTP into the gateway, then the Kafka hops of the saga, including
the outbox relay spans.

![Zipkin trace of one order across six services](docs/screenshots/zipkin.png)

| Kafka UI: saga, retry and DLT topics | Mailpit: emails sent by notification-service |
|---|---|
| ![Kafka UI](docs/screenshots/kafka-ui.png) | ![Mailpit](docs/screenshots/mailpit.png) |

| Swagger UI aggregated in the gateway |
|---|
| ![Swagger UI](docs/screenshots/swagger.png) |

## Features

- **Orchestrated Saga** in order-service with compensation (release stock when payment fails)
- **Transactional outbox**: business change and outgoing message are committed in one database transaction
- **Idempotent consumers**: every listener de-duplicates by `eventId` in the same transaction as its change
- **Non-blocking retries with exponential backoff** (`-retry-0/1/2` topics) and **dead letter topics** with a
  store-and-replay admin API
- **Saga timeout** job that cancels and compensates stuck orders (`FOR UPDATE SKIP LOCKED`)
- **Late-reply refund**: a payment that completes for an already-cancelled order is refunded automatically
- **Idempotency-Key** header on `POST /api/orders`, so client retries never create duplicate orders
- **Chaos mode** in the payment service to demo retries, the DLT and self-healing
- **API Gateway** (Spring Cloud Gateway) with **Eureka** discovery, correlation ids and aggregated Swagger UI
- **Observability**: one Zipkin trace across HTTP and Kafka (through the outbox), correlation ids in every log line,
  Prometheus metrics, liveness/readiness probes with a Kafka health check
- **Tests on real infrastructure**: Testcontainers (Kafka, PostgreSQL, Mailpit), Awaitility, JaCoCo, plus a
  Docker Compose smoke test in CI

## Architecture

```mermaid
flowchart LR
    client([Client]) --> gw[api-gateway :8080]
    gw -. discovers .-> eureka[(discovery-server<br/>Eureka :8761)]
    gw --> order[order-service<br/>saga orchestrator]
    gw --> inventory[inventory-service]
    gw --> payment[payment-service]
    gw --> notification[notification-service]

    subgraph kafka[Apache Kafka - KRaft]
        ic[[inventory.commands]]
        ir[[inventory.replies]]
        pc[[payment.commands]]
        pr[[payment.replies]]
        oe[[order.events]]
    end

    order -- outbox --> ic & pc & oe
    ic --> inventory -- outbox --> ir --> order
    pc --> payment -- outbox --> pr --> order
    oe --> notification --> mailpit[(Mailpit SMTP)]

    order --- odb[(orders_db)]
    inventory --- idb[(inventory_db)]
    payment --- pdb[(payment_db)]
    notification --- ndb[(notification_db)]

    order & inventory & payment & notification & gw -. spans .-> zipkin[(Zipkin)]
```

Each service owns its database (one PostgreSQL container, four databases, Flyway migrations). Services never call
each other over HTTP; the only synchronous traffic is client → gateway → service. More detail, ER diagrams and the
topic table: [docs/architecture.md](docs/architecture.md).

## The Saga

**Happy path**

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant K as Kafka
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service
    C->>O: POST /api/orders (Idempotency-Key)
    O-->>C: 202 Accepted, status PENDING
    O->>K: ReserveInventoryCommand (outbox)
    K->>I: reserve all lines or none
    I->>K: InventoryReserved
    K->>O: status INVENTORY_RESERVED
    O->>K: ProcessPaymentCommand
    K->>P: debit wallet
    P->>K: PaymentCompleted
    K->>O: status CONFIRMED
    O->>K: OrderConfirmed
    K->>N: email "Your order is confirmed"
```

**Payment declined, with compensation**

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant K as Kafka
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service
    O->>K: ProcessPaymentCommand
    K->>P: wallet balance too low
    P->>K: PaymentFailed (INSUFFICIENT_FUNDS)
    K->>O: start compensation (status stays INVENTORY_RESERVED)
    O->>K: ReleaseInventoryCommand
    K->>I: give reserved stock back
    I->>K: InventoryReleased
    K->>O: status CANCELLED (PAYMENT_FAILED)
    O->>K: OrderCancelled
    K->>N: email "Payment declined, order cancelled"
```

**Order states**

```mermaid
stateDiagram-v2
    [*] --> PENDING: order placed
    PENDING --> INVENTORY_RESERVED: InventoryReserved
    PENDING --> CANCELLED: InventoryRejected (OUT_OF_STOCK) / timeout
    INVENTORY_RESERVED --> CONFIRMED: PaymentCompleted
    INVENTORY_RESERVED --> COMPENSATING: PaymentFailed
    COMPENSATING --> CANCELLED: InventoryReleased (PAYMENT_FAILED)
    INVENTORY_RESERVED --> CANCELLED: timeout (TIMEOUT)
    COMPENSATING --> CANCELLED: timeout (keeps PAYMENT_FAILED)
    CONFIRMED --> [*]
    CANCELLED --> [*]

    note right of COMPENSATING: status INVENTORY_RESERVED with compensation_reason set (sagaStep RELEASING_INVENTORY)
```

The whole flow lives in one class:
[`OrderSagaOrchestrator`](order-service/src/main/java/com/orderflow/order/saga/OrderSagaOrchestrator.java). Every
edge case (duplicates, late replies, timeouts) is described in [docs/saga.md](docs/saga.md).

## Reliability patterns

**Transactional outbox.** Writing to the database and then "hoping" the Kafka send works is the dual-write problem.
Business code calls [`OutboxPublisher`](messaging-support/src/main/java/com/orderflow/messaging/outbox/OutboxPublisher.java)
(`Propagation.MANDATORY`) which stores the message in `outbox_event` inside the business transaction.
[`OutboxRelay`](messaging-support/src/main/java/com/orderflow/messaging/outbox/OutboxRelay.java) publishes rows with
`SELECT ... FOR UPDATE SKIP LOCKED`, so several instances never publish the same row.

```mermaid
flowchart LR
    A[Business method] -->|one DB transaction| B[(orders + outbox_event)]
    R[OutboxRelay every 500 ms] -->|FOR UPDATE SKIP LOCKED| B
    R -->|send, wait for ack, mark published| K[[Kafka topic]]
```

**Idempotent consumer.** Kafka delivers at least once.
[`IdempotencyGuard`](messaging-support/src/main/java/com/orderflow/messaging/idempotency/IdempotencyGuard.java)
inserts `(eventId, consumer)` with `ON CONFLICT DO NOTHING` in the listener's transaction: duplicates are skipped, and
a failed attempt rolls the marker back so the retry is processed. payment-service also has `UNIQUE(order_id)`, so a
customer can never be charged twice.

**Retry topics, DLT and replay.** One
[`RetryTopicConfiguration`](messaging-support/src/main/java/com/orderflow/messaging/kafka/RetryTopicsConfiguration.java)
gives every listener 4 attempts with 1s/2s/4s backoff on separate topics (the main topic keeps flowing). Bad data
(deserialization, validation, unknown type) skips the retries. The
[`DeadLetterHandler`](messaging-support/src/main/java/com/orderflow/messaging/kafka/DeadLetterHandler.java) stores
each dead letter, logs it with the correlation id and counts `orderflow.dlt.messages`. Operators replay it through
the outbox.

```mermaid
flowchart LR
    M[[payment.commands]] -->|fails| R0[[-retry-0<br/>after 1s]]
    R0 -->|fails| R1[[-retry-1<br/>after 2s]]
    R1 -->|fails| R2[[-retry-2<br/>after 4s]]
    R2 -->|fails| D[[payment.commands-dlt]]
    M -->|bad data| D
    D --> H[DeadLetterHandler] --> T[(dead_letter)]
    T -->|POST .../replay| O[outbox] --> M
```

**Saga timeout.** [`SagaTimeoutJob`](order-service/src/main/java/com/orderflow/order/saga/SagaTimeoutJob.java)
cancels orders stuck longer than `orderflow.saga.timeout` (2 minutes) and releases their stock. Release is
idempotent, so it is safe even when nothing was reserved.

**Late reply refund.** If payment-service was down, the order may already be cancelled by the timeout when the payment
finally succeeds. The orchestrator then sends `RefundPaymentCommand` instead of silently keeping the money.

**Idempotency-Key.** `POST /api/orders` with the same key returns the original order (`200`,
`Idempotent-Replayed: true`). A unique constraint settles concurrent duplicates.

**Partition key = orderId.** Every message is keyed by order id, so all messages of one order go to the same
partition and are consumed in order. For example, a timeout's release can never overtake that order's reservation.

## Orchestration vs choreography

| | Orchestration (used here) | Choreography |
|---|---|---|
| Where the flow lives | One class (`OrderSagaOrchestrator`) | Spread over every service's event handlers |
| Order state | Always known in one place | Has to be rebuilt from events |
| Adding a step | Change the orchestrator | Change several services, risk cycles |
| Coupling | Orchestrator knows the participants | Services only know events |
| Single point of logic | Yes (simpler to reason about, but central) | No |

Orchestration was chosen because the order lifecycle has real branching (compensation, timeouts, refunds) that is far
easier to read, test and debug in one state machine. Choreography fits better when steps are independent and many
teams own them.

## Tech stack

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 4.2.0, Spring Cloud 2026.0.0 (Gateway server WebFlux, Netflix Eureka) |
| Messaging | Apache Kafka 4.4.0 (KRaft), Spring for Apache Kafka 4.2 |
| Database | PostgreSQL 17, Flyway, Spring Data JPA (Hibernate 7) |
| API docs | springdoc-openapi 3.3.0 (aggregated in the gateway) |
| Observability | Micrometer Tracing + Zipkin, Prometheus registry, Actuator, Kafka UI, Mailpit |
| Tests | JUnit 5, Testcontainers 2, Awaitility, AssertJ, JaCoCo |
| Build and delivery | Maven multi-module + wrapper, multi-stage Docker, Docker Compose, GitHub Actions, GHCR |

## Getting started

**Prerequisites:** Docker Desktop with at least 6 GB of memory. Java 21 only if you want to build or test outside Docker.

```bash
docker compose up --build -d      # 11 containers; the first build takes a few minutes
./scripts/smoke-test.sh           # optional: end-to-end check (needs curl and jq)
```

| URL | What |
|---|---|
| http://localhost:8080/swagger-ui.html | Swagger UI for all four services (through the gateway) |
| http://localhost:8761 | Eureka dashboard |
| http://localhost:8090 | Kafka UI: topics, messages, consumer groups |
| http://localhost:9411 | Zipkin: distributed traces |
| http://localhost:8025 | Mailpit: the emails sent by notification-service |

**Seeded data**

| Id | What |
|---|---|
| `11111111-1111-1111-1111-111111111111` | Customer with 1000.00 in the wallet |
| `33333333-3333-3333-3333-333333333333` | Customer with 5.00 (payment will fail) |
| `22222222-2222-2222-2222-222222222222` | Mechanical Keyboard, 89.99, stock 50 |
| `44444444-4444-4444-4444-444444444444` | Wireless Mouse, 29.99, stock 100 |
| `55555555-5555-5555-5555-555555555555` | 27-inch Monitor, 249.00, stock 20 |
| `66666666-6666-6666-6666-666666666666` | Noise-Cancelling Headset, 149.00, stock 30 |
| `77777777-7777-7777-7777-777777777777` | 4K Webcam, 99.00, **stock 0** (out of stock) |

**Try it**

```bash
# Happy path: CONFIRMED within a second or two, then check the email in Mailpit
curl -s -X POST localhost:8080/api/orders -H "Content-Type: application/json" -H "Idempotency-Key: demo-1" \
  -d '{"customerId":"11111111-1111-1111-1111-111111111111","customerEmail":"me@test.com","currency":"EUR",
       "lines":[{"productId":"22222222-2222-2222-2222-222222222222","quantity":2,"unitPrice":89.99}]}'
curl -s localhost:8080/api/orders/<orderId>
curl -s localhost:8080/api/orders/<orderId>/history

# Out of stock -> CANCELLED (OUT_OF_STOCK)
curl -s -X POST localhost:8080/api/orders -H "Content-Type: application/json" \
  -d '{"customerId":"11111111-1111-1111-1111-111111111111","customerEmail":"me@test.com","currency":"EUR",
       "lines":[{"productId":"77777777-7777-7777-7777-777777777777","quantity":1,"unitPrice":99.00}]}'

# Payment declined -> stock released (compensation) -> CANCELLED (PAYMENT_FAILED)
curl -s -X POST localhost:8080/api/orders -H "Content-Type: application/json" \
  -d '{"customerId":"33333333-3333-3333-3333-333333333333","customerEmail":"me@test.com","currency":"EUR",
       "lines":[{"productId":"22222222-2222-2222-2222-222222222222","quantity":1,"unitPrice":89.99}]}'
curl -s localhost:8080/api/inventory/products/22222222-2222-2222-2222-222222222222

# Chaos mode: 70% of charges fail with a technical error. Watch payment.commands-retry-0/1/2 in Kafka UI;
# most orders still end CONFIRMED thanks to the retries.
curl -s -X PUT localhost:8080/api/payments/admin/chaos -H "Content-Type: application/json" -d '{"failureRate":0.7}'

# Every charge fails: the command ends in payment.commands-dlt and the saga timeout cancels the order (2 min)
curl -s -X PUT localhost:8080/api/payments/admin/chaos -H "Content-Type: application/json" -d '{"failureRate":1.0}'
curl -s localhost:8080/api/payments/admin/dead-letters

# Turn chaos off and replay the dead letter: the payment now succeeds for a cancelled order,
# so the saga refunds it automatically (GET /api/payments/<orderId> shows REFUNDED)
curl -s -X PUT localhost:8080/api/payments/admin/chaos -H "Content-Type: application/json" -d '{"failureRate":0}'
curl -s -X POST localhost:8080/api/payments/admin/dead-letters/<deadLetterId>/replay
```

**Run the apps from the IDE:** start only the infrastructure with `docker compose up -d kafka postgres kafka-ui zipkin
mailpit` (or `make infra`). The apps' defaults then point at Kafka `localhost:29092` and PostgreSQL `localhost:5433`
(`orderflow`/`orderflow`). Start `discovery-server` first.

## Running the tests

```bash
./mvnw verify      # Docker must be running: Testcontainers starts Kafka, PostgreSQL and Mailpit
```

- **Unit tests** (`*Test`, surefire): message serialization for every type, poison-message handling, gateway
  routing and correlation ids.
- **Integration tests** (`*IT`, failsafe, real Kafka + PostgreSQL):
  - order-service: REST contract, all saga paths (happy, out of stock, payment failed with compensation,
    duplicate replies, timeout, late payment refund)
  - inventory-service: all-or-nothing reservation, idempotent release, 10 concurrent orders for the last 5 items
    without overselling
  - payment-service: charge, decline, no double charge, refund, chaos → DLT → replay, poison message
  - notification-service: emails received by a Mailpit container, HTML escaping, duplicates
  - messaging-support: outbox relay, two relays in parallel never publish a row twice, idempotency guard
- **Coverage:** `coverage-report/target/site/jacoco-aggregate/index.html` (unit + integration tests, all modules).
- **End to end:** `./scripts/smoke-test.sh` against the running Compose stack.

## CI/CD

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every push and pull request:

1. **build-and-test**: `./mvnw -B verify` with Testcontainers; uploads test and coverage reports and writes a test
   summary.
2. **e2e**: `docker compose up --build --wait`, runs the smoke test, dumps logs on failure, always tears down.
3. **publish-images** (pushes to `main` only): builds the six images with Buildx (GitHub Actions cache per module) and
   pushes `ghcr.io/<owner>/orderflow-<module>:latest` and `:<sha>`.

Dependabot keeps Maven dependencies, base images, Compose images and Actions up to date.

## Project structure

```
orderflow/
├── common-events/          message records (SagaMessage), type registry, topic and header names
├── messaging-support/      auto-configuration: outbox, idempotency, retry/DLT, correlation id, tracing,
│                           ProblemDetail errors, Kafka health; Flyway scripts in db/messaging
├── discovery-server/       Eureka server (:8761)
├── api-gateway/            Spring Cloud Gateway (:8080), correlation id, Swagger aggregation
├── order-service/          REST API + saga orchestrator + timeout job (:8081, orders_db)
├── inventory-service/      products, stock, reservations (:8082, inventory_db)
├── payment-service/        fake payment gateway, wallets, chaos mode, refunds (:8083, payment_db)
├── notification-service/   emails through SMTP (:8084, notification_db)
├── coverage-report/        aggregated JaCoCo report
├── docker/postgres/        creates the four databases
├── scripts/smoke-test.sh   end-to-end test against Docker Compose
├── docs/                   architecture.md, saga.md, PLAN.md (the original build plan)
├── Dockerfile              one multi-stage image definition for every app (ARG MODULE)
├── docker-compose.yml      the full stack (11 containers)
└── Makefile                up, infra, down, logs, smoke, test
```

## What I would do next in production

- Kafka with 3 brokers, replication factor 3 and `min.insync.replicas=2`
- A schema registry with Avro or Protobuf contracts instead of JSON with a type header
- Debezium CDC on the outbox table instead of polling
- Kubernetes with Helm charts, HPA and the existing liveness/readiness probes
- Resilience4j circuit breakers and rate limiting at the gateway
- Authentication with OAuth2/OpenID Connect (Keycloak) at the gateway, tokens relayed to the services
- Prometheus + Grafana dashboards and alerts on `orderflow.dlt.messages` and saga duration
- Real prices from inventory instead of trusting `unitPrice` sent by the client

## Decisions

Choices made where the plan was ambiguous, an artifact changed in Boot 4.2 / Spring Cloud 2026.0, or a more robust
option existed:


- **PostgreSQL host port 5433** (container port 5432). Port 5432 is often taken by a local PostgreSQL. Override with `POSTGRES_HOST_PORT`.
- **Maven 3.9.16 via the "only-script" wrapper** (`mvnw` downloads Maven itself; no `maven-wrapper.jar` committed).
- **`.gitattributes` forces LF** so `mvnw` works inside Linux containers even when cloned on Windows.
- **Correlation id and access logging are `WebFilter`s**, not gateway `GlobalFilter`s, so they also run for requests that match no route (the 404 ProblemDetail carries the id too).
- **Gateway test uses the JDK's built-in `HttpServer` as a stub** instead of WireMock: no extra dependency, and a test profile replaces the `lb://` routes with a static route.
- **Gateway properties use the new `spring.cloud.gateway.server.webflux.*` prefix** (Spring Cloud Gateway 5.x).
- **Pre-serialized outbox payloads are sent as `byte[]`** through a `DelegatingByTypeSerializer` (bytes, `SagaMessage` objects as JSON, unreadable messages as raw bytes). The relay therefore never parses JSON twice.
- **Unreadable records become an `UnreadableMessage` value** (the `ErrorHandlingDeserializer` failed-deserialization function) instead of `null`. Listeners reject them as non-retryable, so poison messages reach the DLT with their original bytes and can still be stored in `dead_letter`.
- **`processed_message` has a composite key `(event_id, consumer)`**, and duplicates are detected with `INSERT ... ON CONFLICT DO NOTHING`, because a failed insert would abort the whole PostgreSQL transaction.
- **`outbox_event.seq` (identity column) orders the relay**, because `created_at` can tie inside one transaction.
- **Saga topics are declared in messaging-support** (one `KafkaAdmin.NewTopics` bean shared by every service) rather than only in order-service. Services can then start in any order with broker auto-creation off.
- **Shared ProblemDetail advice lives in messaging-support**, so all four services return identical error bodies, with a field-level `errors` map for validation failures.
- **Entities with Java-generated UUIDs extend `AssignedIdEntity` (`Persistable`)**, so `save()` does an INSERT instead of a SELECT followed by `merge`.
- **`GET /api/orders` returns summaries without lines** (one query per page). `GET /api/orders/{id}` fetches lines with an entity graph. Neither does N+1 queries.
- **A repeated `Idempotency-Key` returns `200` with an `Idempotent-Replayed: true` header.** A race between two requests with the same key is resolved by the unique constraint.
- **Integration tests are added with each service** (not all at the end in Step 11), so `./mvnw verify` covers every step from Step 5 on.
- **Seeded product ids**: `2222…` Mechanical Keyboard (50), `4444…` Wireless Mouse (100), `5555…` 27-inch Monitor (20), `6666…` Headset (30), `7777…` 4K Webcam (0, for the OUT_OF_STOCK demo). `3333…` is a customer id, so it is not used for a product.
- **A saga timeout cancels the order immediately** and sends `ReleaseInventoryCommand` plus `OrderCancelled` at once, instead of waiting for `InventoryReleased`. The customer gets an answer even if inventory-service is down, and the release is idempotent. A compensation that is stuck keeps its real reason (`PAYMENT_FAILED`) rather than `TIMEOUT`.
- **`PaymentFailed` leaves the order `INVENTORY_RESERVED` with a `compensation_reason`** (saga step `RELEASING_INVENTORY`) until the stock is released. The history records this as `COMPENSATING_PAYMENT_FAILED`.
- **Refunds need no reply message**: payment-service marks the payment `REFUNDED` and credits the wallet, which is visible through `GET /api/payments/{orderId}`.
- **`reservedQuantity` includes confirmed orders.** No shipping service turns reserved stock into shipped stock, which is out of scope.
- **Retry policy is one `RetryTopicConfiguration` bean** in messaging-support with a shared DLT handler, not `@RetryableTopic` copied on each listener. Each service lists its consumed topics in `orderflow.retry.topics`. It's the plan's "one place" option.
- **Dead letters keep the root-cause exception** (`kafka_exception-cause-fqcn`). Poison messages are recorded as `DeserializationException` with their raw payload and are marked not replayable.
- **The dead letter admin API is mounted under each service's prefix** (`orderflow.api.base-path`), e.g. `/api/payments/admin/dead-letters`, so it is reachable through the gateway.
- **Tracing uses `spring-boot-starter-zipkin` (Micrometer Tracing with the Brave bridge)**, not the OTel bridge. In Boot 4.2 the OTel bridge only exports OTLP, which a plain Zipkin server can't receive, so Brave is the supported path to Zipkin. Propagation is W3C `traceparent`, as the OTel bridge would use.
- **The outbox stores `traceparent`** and the relay publishes inside a span with that parent. One trace therefore covers gateway → order → inventory → payment → notification even though the relay runs on a scheduler thread.
- **Kafka health is a custom `KafkaHealthIndicator`** (Boot ships none). It is part of the readiness group with the database.
- **Order metrics are recorded after commit** (`TransactionSynchronization`), so retried listener attempts are not double counted.
- **The dead letter admin controller is registered only when `orderflow.api.base-path` is set**, because it is mounted under that prefix.
- **Coverage**: JaCoCo merges unit and integration test coverage per module (`target/site/jacoco`). The `coverage-report` module aggregates all modules into `coverage-report/target/site/jacoco-aggregate/index.html`.
- **Docker build caching**: `dependency:go-offline -DexcludeGroupIds=com.orderflow` (sibling modules cannot be resolved from a remote repository) runs in its own layer before the sources are copied. The package step stays online, so anything go-offline misses (plugin providers) is still fetched.
- **Kafka and PostgreSQL also publish host ports** (29092, 5433) so the apps can run from the IDE. The six apps are reachable only through the gateway, except Eureka's dashboard.

## License

[MIT](LICENSE)
