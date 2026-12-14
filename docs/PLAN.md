# OrderFlow: Event-Driven Order Processing System
### Project plan + step-by-step Claude Code prompts

Versions checked on 14 Dec 2026. If Claude Code suggests older versions, tell it to use these.

---

## 1. What you are building

**OrderFlow** is a small e-commerce backend made of independent Spring Boot microservices that talk to each other through **Apache Kafka** instead of direct HTTP calls. A customer places an order through an **API Gateway**; the order then moves through inventory reservation and payment as a **Saga**. If any step fails, earlier steps are **undone (compensated)** automatically, so the system never ends up with "stock reserved but order failed" or "money taken but no stock".

| Service | Responsibility | Own database |
|---|---|---|
| **api-gateway** | Single entry point (port 8080). Routes `/api/orders/**`, `/api/inventory/**`, `/api/payments/**`, `/api/notifications/**` to services found through Eureka. Adds a correlation id, aggregates Swagger. | none |
| **discovery-server** | Eureka server. Every service registers here; the gateway looks them up by name (`lb://order-service`). | none |
| **order-service** | REST API to create and read orders. **Saga orchestrator**: sends commands, listens for replies, decides next step or compensation, handles saga timeouts. | `orders_db` |
| **inventory-service** | Products and stock. Reserves stock for an order and releases it on compensation. | `inventory_db` |
| **payment-service** | Simulated payment gateway. Charges or declines. Can be told to fail randomly to demonstrate retries and DLT. | `payment_db` |
| **notification-service** | Listens to order outcome events and sends emails (captured by Mailpit, a fake SMTP inbox with a web UI). | `notification_db` |

### The happy path and the failure path

```
Happy path:
  POST /api/orders ─► Order PENDING
     └─► ReserveInventory command ─► inventory OK ─► InventoryReserved
           └─► ProcessPayment command ─► payment OK ─► PaymentCompleted
                 └─► Order CONFIRMED ─► OrderConfirmed event ─► email "Your order is confirmed"

Failure path (payment declined):
  ... InventoryReserved ─► ProcessPayment ─► PaymentFailed
        └─► ReleaseInventory command (COMPENSATION) ─► InventoryReleased
              └─► Order CANCELLED ─► OrderCancelled event ─► email "Payment declined, order cancelled"

Transient failure (payment provider down):
  payment listener throws ─► retry topic after 1s ─► 2s ─► 4s ─► still failing ─► payment.commands-dlt
  DLT handler logs it + stores it ─► admin can replay it later via REST
```

### Key design choices (the "senior engineer" part)

1. **Orchestration Saga** (order-service is the orchestrator) rather than choreography. Easier to read, the whole flow lives in one class, and the order's state is always known. The README will explain the choreography alternative and the trade-offs, which is a common interview question.
2. **Transactional Outbox**: a service never writes to its DB and then "hopes" the Kafka send works. It writes the business row and an `outbox_event` row in the **same DB transaction**; a relay publishes outbox rows to Kafka. This solves the dual-write problem.
3. **Idempotent consumers**: Kafka is at-least-once, so every listener records the `eventId` it processed in a `processed_message` table and skips duplicates.
4. **Retries with backoff + Dead Letter Topics** using Spring Kafka `@RetryableTopic` (non-blocking retries), with a clear split between retryable errors (timeouts) and non-retryable ones (bad data goes straight to DLT).
5. **Message key = orderId**, so all events for one order land in the same partition and stay in order.
6. **Saga timeout**: a scheduler cancels and compensates orders stuck in a step too long (e.g. a service was down).
7. **Idempotency-Key header** on `POST /api/orders`, so a client retry does not create two orders.
8. **Database per service** (one Postgres container, four databases) and Flyway migrations.
9. **Observability**: correlation id from gateway to every Kafka message, distributed tracing to Zipkin, Kafka UI to inspect topics, Actuator health.

---

## 2. Tech stack (checked 14 Dec 2026)

| Layer | Technology | Version |
|---|---|---|
| Language | Java (LTS) | 21 |
| Framework | Spring Boot | 4.2.0 |
| Cloud | Spring Cloud release train | 2026.0.0 (supports Boot 4.2.0) |
| Gateway | Spring Cloud Gateway (server, WebFlux flavour) | 5.1.x (from the train) |
| Discovery | Spring Cloud Netflix Eureka | 5.1.x (from the train) |
| Messaging | Apache Kafka in KRaft mode (no ZooKeeper), image `apache/kafka:4.4.0` | 4.4.0 |
| Kafka client | Spring for Apache Kafka | managed by Boot 4.2 |
| Database | PostgreSQL + Flyway | 17 |
| API docs | springdoc-openapi | 3.3.0 |
| Tests | JUnit 5, Testcontainers (Kafka + Postgres via `@ServiceConnection`), Awaitility | managed by Boot 4.2 |
| Observability | Actuator, Micrometer Tracing (OpenTelemetry bridge), Zipkin, Kafka UI (`kafbat/kafka-ui`) | latest images |
| Email | Mailpit (fake SMTP + web inbox) | latest image |
| Build | Maven multi-module + Maven wrapper | |
| Containers | Docker multi-stage builds, Docker Compose | |
| CI | GitHub Actions: build + tests, end-to-end smoke test on Compose, push images to GHCR | |

Sources: [Spring Cloud 2026.0 reference](https://docs.spring.io/spring-cloud-release/reference/2026.0/index.html), [Kafka releases](https://kafka.apache.org/blog/releases/), [apache/kafka on Docker Hub](https://hub.docker.com/r/apache/kafka/tags).

---

## 3. What it achieves (what a reviewer sees)

- One `docker compose up --build` starts **11 containers**: gateway, Eureka, 4 services, Kafka, Postgres, Kafka UI, Zipkin, Mailpit.
- You can place an order in Swagger, watch the events flow in Kafka UI, see the trace across services in Zipkin and the email in Mailpit.
- You can **break things on purpose** (decline payments, make payment-service flaky, stop inventory-service) and show that the system heals: retries, DLT, compensation, timeouts.
- Green CI badge, Testcontainers tests on real Kafka and Postgres, an end-to-end smoke test, Mermaid diagrams in the README.

## 4. What you will learn

- Kafka fundamentals in practice: topics, partitions, keys, consumer groups, offsets, at-least-once delivery, KRaft.
- Saga pattern (orchestration vs choreography) and compensating transactions.
- Transactional outbox, idempotent consumers, exactly-once vs at-least-once trade-offs.
- Non-blocking retries, exponential backoff, dead letter topics and replaying failed messages.
- Service discovery (Eureka) and API Gateway routing, filters and load balancing.
- Database-per-service, Flyway, optimistic locking for stock.
- Distributed tracing and correlation ids across async boundaries.
- Testcontainers with multiple containers, testing async flows with Awaitility.
- Multi-module Maven, multi-stage Docker, Compose health checks, GitHub Actions with service jobs and GHCR.
- Interview answers for: "How do you keep data consistent across microservices?", "What happens if Kafka is down?", "How do you avoid processing a message twice?"

---

## 5. How to use this file with Claude Code

1. Create an empty folder `orderflow`, run `git init`, open a terminal there and start `claude`.
2. Paste **Prompt 0**. It creates `CLAUDE.md`, the project's permanent memory. Claude Code reads it automatically in every session, so you never need to re-explain the project.
3. Paste Prompts 1 to 14 **one at a time**. For big steps (4 to 8) press **Shift+Tab** to switch to **plan mode** first, read the plan, then approve.
4. After each step, run the **Check** command yourself. Only move on when it passes. Then tell Claude Code: `commit this step` (each prompt also asks it to commit).
5. Between steps, type `/clear` to start with a fresh context. CLAUDE.md keeps the rules; this keeps Claude Code fast and focused.
6. If something fails, paste: `Fix this without changing the design in CLAUDE.md: <error output>`.
7. Have Docker Desktop running the whole time (Testcontainers and Compose need it). Give Docker at least 6 GB RAM.

---

## Prompt 0: CLAUDE.md (project memory, paste first)

```
I am building a portfolio project for my GitHub/resume. I am a Java Spring Boot developer with beginner-to-moderate DevOps skills. We will build it step by step; I will give you one step at a time. Do NOT build ahead of the step I give you.

Your first job: create a CLAUDE.md file in the repo root containing everything below (rewrite it cleanly as project instructions for yourself), then reply with a one-paragraph summary of the plan. Do not write any code yet.

=== CLAUDE.md content ===

# OrderFlow

Event-driven order processing system: Spring Boot microservices communicating through Apache Kafka, with an orchestrated Saga, compensation, retries, dead letter topics, an API Gateway and Eureka discovery.

## Tech stack (use exactly these)
- Java 21, Maven multi-module with Maven wrapper (./mvnw)
- Spring Boot 4.2.0 (spring-boot-starter-parent 4.2.0)
- Spring Cloud 2026.0.0 BOM (spring-cloud-dependencies) - Gateway and Netflix Eureka come from it
- Spring for Apache Kafka (version managed by Boot)
- Apache Kafka 4.4.0 in KRaft mode, Docker image apache/kafka:4.4.0
- PostgreSQL 17 + Flyway (with flyway-database-postgresql). No H2 anywhere, not even tests.
- springdoc-openapi 3.3.0 (webmvc-ui in services, webflux-ui in gateway)
- Tests: JUnit 5, Spring Boot Test, Testcontainers (Kafka + PostgreSQL via @ServiceConnection), Awaitility
- Observability: Actuator, Micrometer Tracing with OpenTelemetry bridge, Zipkin exporter
- Docker multi-stage builds, Docker Compose, GitHub Actions CI
- No Lombok. Use Java records for DTOs and events; plain classes for JPA entities.
If an artifact name changed in Boot 4.x / Spring Cloud 2026.0 (for example Gateway is now spring-cloud-starter-gateway-server-webflux, and Boot 4 has modular starters), use the correct new name and tell me.

## Modules
orderflow/
├── pom.xml                      (parent: modules list, Boot parent, Spring Cloud BOM, Java 21)
├── common-events/               (plain jar: event/command records, topic names, shared headers. No Spring Boot app.)
├── messaging-support/           (jar with Spring auto-configuration: transactional outbox, idempotent consumer, correlation id propagation)
├── discovery-server/            (Eureka server, port 8761)
├── api-gateway/                 (Spring Cloud Gateway, port 8080)
├── order-service/               (port 8081, saga orchestrator, orders_db)
├── inventory-service/           (port 8082, inventory_db)
├── payment-service/             (port 8083, payment_db)
├── notification-service/        (port 8084, notification_db)
├── docker/                      (postgres init script creating the 4 databases)
├── scripts/smoke-test.sh        (end-to-end test against docker compose)
├── docker-compose.yml
├── .github/workflows/ci.yml
├── docs/                        (architecture.md, saga.md with Mermaid diagrams)
└── README.md
Base package: com.orderflow.<module> (e.g. com.orderflow.order)

## Saga design (orchestration, order-service is the orchestrator)
Order statuses: PENDING -> INVENTORY_RESERVED -> CONFIRMED, or -> CANCELLED (with cancelReason).
Topics (all keyed by orderId, 3 partitions, created via NewTopic beans in local/dev):
- inventory.commands : ReserveInventoryCommand, ReleaseInventoryCommand
- inventory.replies  : InventoryReserved, InventoryRejected, InventoryReleased
- payment.commands   : ProcessPaymentCommand
- payment.replies    : PaymentCompleted, PaymentFailed
- order.events       : OrderConfirmed, OrderCancelled (consumed by notification-service)
Retry topics and -dlt topics are created by @RetryableTopic.
Flow:
1. POST /api/orders -> save order PENDING + outbox ReserveInventoryCommand (same transaction)
2. InventoryReserved -> status INVENTORY_RESERVED + outbox ProcessPaymentCommand
   InventoryRejected -> CANCELLED (reason OUT_OF_STOCK) + outbox OrderCancelled
3. PaymentCompleted -> CONFIRMED + outbox OrderConfirmed
   PaymentFailed -> outbox ReleaseInventoryCommand (compensation), status stays until InventoryReleased
4. InventoryReleased -> CANCELLED (reason PAYMENT_FAILED) + outbox OrderCancelled
5. Saga timeout job: orders in PENDING/INVENTORY_RESERVED longer than orderflow.saga.timeout (default 2m) -> compensate (release inventory if reserved) and cancel with reason TIMEOUT.

## Messaging rules
- Every message is a Java record implementing a common interface with: eventId (UUID), orderId (UUID), occurredAt (Instant), type. JSON serialized with Jackson. Add a "__TypeId__"-style type header or a type field so one topic can carry several record types; consumers must not depend on producer class names (use type mappings).
- NEVER call KafkaTemplate directly from business code. Business code saves an OutboxEvent in the same @Transactional method; the OutboxRelay publishes it.
- Every @KafkaListener is idempotent: check/insert eventId in processed_message inside the same transaction as the business change; duplicates are logged and skipped.
- Retries: @RetryableTopic with exponential backoff (1s, x2, 4 attempts) and a @DltHandler that saves the failed message to a dead_letter table. Validation/deserialization errors are non-retryable and go straight to DLT.
- Correlation id: gateway adds X-Correlation-Id if missing; services copy it into MDC, into outbox rows and into a Kafka header; listeners restore it into MDC. Log pattern includes it.

## Coding rules
- Layered: Controller -> Service -> Repository. Controllers never use repositories.
- Controllers take/return DTO records, never JPA entities.
- Constructor injection only.
- Bean Validation with @Valid on all request bodies.
- Errors return JSON via @RestControllerAdvice using Spring ProblemDetail (RFC 9457).
- Money as BigDecimal (NUMERIC(19,2)); timestamps as Instant (TIMESTAMPTZ); ids as UUID.
- spring.jpa.hibernate.ddl-auto=validate, open-in-view=false. Schema only via Flyway.
- Config in application.yml under "orderflow:" bound to @ConfigurationProperties records. Secrets/hosts via env vars with local defaults.
- Every REST endpoint has @Operation/@Tag for Swagger.
- Readable code for a reviewer; short comments only where the "why" is not obvious.

## Workflow rules for you (Claude Code)
- Do only the step I ask for. At the end of each step: list files created/changed, run ./mvnw -q -pl <changed modules> -am verify (or the step's check) yourself if Docker is available, fix failures, then give me the exact check command.
- After the step passes, make one git commit with a conventional message (feat:, test:, ci:, docs:).
- Never disable or skip a failing test to get green.
- If something in this file is impossible or a version/artifact does not exist, stop and tell me instead of guessing.

=== end ===
```

**Check:** `cat CLAUDE.md` shows the content. Claude Code replied with a summary and wrote no code.

---

## Prompt 1: Multi-module skeleton + local infrastructure

```
STEP 1: Create the multi-module Maven skeleton and the local infrastructure. Follow CLAUDE.md.

1. Parent pom.xml: spring-boot-starter-parent 4.2.0, java.version 21, spring-cloud-dependencies 2026.0.0 imported in dependencyManagement, springdoc version property 3.3.0, modules in the order: common-events, messaging-support, discovery-server, api-gateway, order-service, inventory-service, payment-service, notification-service. Add the Maven wrapper.
2. Create each module with its own pom.xml and an empty main class (for the 6 apps) annotated @SpringBootApplication, plus a minimal application.yml with spring.application.name and server.port from CLAUDE.md. common-events and messaging-support are plain jars (no spring-boot-maven-plugin repackage).
3. docker-compose.yml with INFRASTRUCTURE ONLY for now:
   - kafka: apache/kafka:4.4.0, single-node KRaft (broker+controller), listeners for both the docker network (kafka:9092) and the host (localhost:29092 or similar; explain which port the apps use when run from the IDE), auto topic creation OFF, healthcheck using kafka-topics.sh --list.
   - postgres: postgres:17-alpine, user/password orderflow/orderflow, init script docker/postgres/init.sql creating orders_db, inventory_db, payment_db, notification_db; healthcheck pg_isready; named volume.
   - kafka-ui: kafbat/kafka-ui on port 8090 connected to kafka.
   - zipkin: openzipkin/zipkin on 9411.
   - mailpit: axllent/mailpit with SMTP 1025 and web UI 8025.
4. .gitignore (Java, Maven, IntelliJ, VS Code, .env) and .editorconfig.
5. A short README stub with "how to start infra".

Check:
  ./mvnw -q verify
  docker compose up -d && docker compose ps     (all healthy)
  open http://localhost:8090 (Kafka UI), http://localhost:8025 (Mailpit), http://localhost:9411 (Zipkin)
```

---

## Prompt 2: Eureka discovery server + API Gateway

```
STEP 2: Build discovery-server and api-gateway.

discovery-server:
- spring-cloud-starter-netflix-eureka-server, @EnableEurekaServer, port 8761, does not register itself (register-with-eureka=false, fetch-registry=false), actuator health exposed.

api-gateway (Spring Cloud Gateway server, WebFlux flavour):
- Registers with Eureka. Routes (use lb:// URIs):
  /api/orders/**        -> lb://order-service
  /api/inventory/**     -> lb://inventory-service
  /api/payments/**      -> lb://payment-service
  /api/notifications/** -> lb://notification-service
  Plus routes to proxy each service's /v3/api-docs as /<service>/v3/api-docs (rewrite path) for Swagger aggregation.
- A GlobalFilter CorrelationIdFilter: if request has no X-Correlation-Id, generate a UUID; add it to the downstream request and to the response.
- A simple request logging filter (method, path, status, duration, correlation id).
- Gateway-level circuit breaker is NOT needed; keep it simple. Add a fallback JSON for unknown routes via ProblemDetail.
- springdoc-openapi-starter-webflux-ui 3.3.0 with springdoc.swagger-ui.urls listing the 4 services, so http://localhost:8080/swagger-ui.html shows a dropdown of all APIs.
- Each of the 4 business services: add spring-cloud-starter-netflix-eureka-client, spring-boot-starter-actuator, a temporary GET /api/<service>/ping endpoint returning {"service": "...", "status": "ok"} so routing can be tested. Eureka URL from env EUREKA_URL with default http://localhost:8761/eureka.

Write a GatewayRoutingTest in api-gateway using a WireMock or a simple stub to prove the correlation id header is added (no Eureka needed in the test: use a test profile with static routes).

Check (run each app in a separate terminal or from IntelliJ):
  ./mvnw -pl discovery-server spring-boot:run
  ./mvnw -pl api-gateway spring-boot:run
  ./mvnw -pl order-service spring-boot:run
  open http://localhost:8761 (order-service is registered)
  curl -i localhost:8080/api/orders/ping     (200 and an X-Correlation-Id header)
```

---

## Prompt 3: Shared event contracts + messaging-support (outbox, idempotency, correlation id)

```
STEP 3: Build common-events and messaging-support. This is the backbone; take your time and use plan mode.

common-events (plain jar, depends only on jackson-annotations):
- interface SagaMessage { UUID eventId(); UUID orderId(); Instant occurredAt(); String type(); }
- Records (each with a static factory that fills eventId/occurredAt):
  ReserveInventoryCommand(orderId, List<OrderLine(productId UUID, quantity int)>)
  ReleaseInventoryCommand(orderId, reason)
  InventoryReserved(orderId), InventoryRejected(orderId, reason), InventoryReleased(orderId)
  ProcessPaymentCommand(orderId, customerId, amount BigDecimal, currency)
  PaymentCompleted(orderId, paymentId), PaymentFailed(orderId, reason, retryable boolean)
  OrderConfirmed(orderId, customerEmail, total), OrderCancelled(orderId, customerEmail, reason)
- Topics constants class and Headers constants (CORRELATION_ID = "X-Correlation-Id", MESSAGE_TYPE = "message-type").

messaging-support (Spring auto-configuration jar, registered in META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports):
1. OutboxEvent JPA entity: id UUID, aggregateId (orderId), topic, messageKey, messageType, payload (TEXT/JSONB), correlationId, createdAt, publishedAt (nullable), attempts int.
   OutboxRepository, and OutboxPublisher bean with method publish(String topic, SagaMessage message) that MUST be called inside an existing transaction (use Propagation.MANDATORY so misuse fails fast).
2. OutboxRelay: @Scheduled every orderflow.outbox.poll-interval (default 500ms): load up to 100 unpublished rows ordered by createdAt using SELECT ... FOR UPDATE SKIP LOCKED (native query, so two instances of a service do not double-publish), send to Kafka with key=messageKey and headers (message type, correlation id), wait for the send result, mark publishedAt. On failure increment attempts and leave it for the next poll. Plus a cleanup job deleting published rows older than 1 day.
3. ProcessedMessage entity (eventId PK, consumerGroup, processedAt) and an IdempotencyGuard bean: boolean firstTime(UUID eventId, String consumer) that inserts and returns false on duplicate key. Must run inside the listener's transaction.
4. DeadLetter entity (id, topic, messageKey, payload, exceptionClass, exceptionMessage, failedAt, replayedAt) + repository + a DeadLetterService with save(...) and replay(id) (re-publish the original payload to the original topic name without the -dlt suffix, via the outbox).
5. Kafka config: producer with JSON value serializer compatible with Jackson 3 (Boot 4 uses Jackson 3; use the Spring Kafka serializer that matches), acks=all, enable.idempotence=true; consumer with ErrorHandlingDeserializer wrapping the JSON deserializer, type mapping from the message-type header to the record classes, trusted packages com.orderflow.events only, isolation.level=read_committed, auto-offset-reset=earliest.
6. Correlation id: a RecordInterceptor (or listener aspect) that copies the X-Correlation-Id header into MDC for each record and clears it after; a servlet filter that reads X-Correlation-Id into MDC for HTTP requests.
7. Make entities from this jar visible to each service's JPA (use AutoConfigurationPackages.register or @EntityScan carefully so the service's own entities are still scanned) and ship a Flyway migration template: each service will copy V1__messaging_tables.sql (outbox_event, processed_message, dead_letter) into its own db/migration folder. Put the SQL file in messaging-support/src/main/resources/db/messaging/ and configure spring.flyway.locations to include classpath:db/messaging in each service later.
8. Unit tests: message JSON round trip for every record (serialize, deserialize via type header).

Check: ./mvnw -q -pl common-events,messaging-support -am verify
```

---

## Prompt 4: Order service (REST API + orchestrator start)

```
STEP 4: Build order-service. Use plan mode.

Dependencies: web MVC, data JPA, validation, actuator, flyway + flyway-database-postgresql, postgresql, spring-kafka, eureka-client, springdoc webmvc-ui 3.3.0, messaging-support, common-events.

Flyway (orders_db):
- V1__messaging_tables.sql from messaging-support (via locations)
- V2__orders.sql:
  customer_order(id UUID PK, customer_id UUID, customer_email VARCHAR(255), status VARCHAR(30), cancel_reason VARCHAR(50), total NUMERIC(19,2), currency CHAR(3), idempotency_key VARCHAR(100) UNIQUE, created_at, updated_at, version BIGINT)
  order_line(id UUID PK, order_id FK, product_id UUID, quantity INT, unit_price NUMERIC(19,2))
  index on (status, updated_at)

REST (/api/orders, @Tag "Orders"):
1. POST /api/orders, header Idempotency-Key (optional). Body: { customerId, customerEmail, currency, lines: [{ productId, quantity, unitPrice }] } (1..20 lines, quantity 1..100, unitPrice > 0).
   - If the Idempotency-Key was seen before, return the existing order with 200 instead of creating a new one.
   - Saves order PENDING, computes total, and in the SAME transaction calls OutboxPublisher.publish(inventory.commands, ReserveInventoryCommand).
   - Returns 202 Accepted with Location header and the order body (status PENDING). Explain in a comment why 202 and not 201 (the saga finishes asynchronously).
2. GET /api/orders/{id} -> OrderResponse with lines and status.
3. GET /api/orders?customerId=&status=&page=&size= -> paged list.
4. GET /api/orders/{id}/history -> list of status transitions (add an order_status_history table in V2 and write a row on every transition).

Domain: put transition rules in the Order entity (e.g. order.markInventoryReserved(), order.confirm(), order.cancel(reason)); illegal transitions throw IllegalStateException -> 409 Conflict ProblemDetail.

Saga orchestrator class OrderSagaOrchestrator with empty listener methods for now (we wire them in step 7), but create the class and the topic NewTopic beans (5 topics, 3 partitions, replication 1).

Remove the temporary ping endpoint.

Check:
  docker compose up -d
  ./mvnw -pl order-service -am spring-boot:run    (or run from IDE)
  curl -s -X POST localhost:8081/api/orders -H "Content-Type: application/json" -H "Idempotency-Key: abc-1" -d '{"customerId":"11111111-1111-1111-1111-111111111111","customerEmail":"me@test.com","currency":"EUR","lines":[{"productId":"22222222-2222-2222-2222-222222222222","quantity":2,"unitPrice":19.99}]}'
  Repeat the same curl: same order id returned.
  Open Kafka UI -> topic inventory.commands has 1 message with headers message-type and X-Correlation-Id.
```

---

## Prompt 5: Inventory service

```
STEP 5: Build inventory-service. Use plan mode.

Flyway (inventory_db): messaging tables + V2__inventory.sql:
  product(id UUID PK, sku VARCHAR(50) UNIQUE, name, price NUMERIC(19,2), available_quantity INT CHECK (>= 0), reserved_quantity INT CHECK (>= 0), version BIGINT)
  reservation(id UUID PK, order_id UUID UNIQUE, status VARCHAR(20) RESERVED|RELEASED, created_at, released_at)
  reservation_line(reservation_id FK, product_id, quantity)
  V3__seed_products.sql: 5 demo products with FIXED UUIDs (put them in README later), e.g. 22222222-2222-2222-2222-222222222222 "Mechanical Keyboard" qty 50, one product with qty 0 to demo OUT_OF_STOCK.

Kafka listener on inventory.commands (group inventory-service):
- ReserveInventoryCommand: in ONE transaction: idempotency check; if all products exist and have enough available stock, move quantity from available to reserved (optimistic locking via @Version), save reservation RESERVED, outbox InventoryReserved; otherwise outbox InventoryRejected with reason (OUT_OF_STOCK or UNKNOWN_PRODUCT) and change nothing. All-or-nothing across lines.
- ReleaseInventoryCommand: if a RESERVED reservation exists for the order, move quantity back to available, mark RELEASED; outbox InventoryReleased. If already released or none exists, still reply InventoryReleased (compensation must be idempotent and always answer).
- OptimisticLockingFailureException is retryable (it will be handled by @RetryableTopic in step 8; for now just let it throw).

REST (/api/inventory, @Tag "Inventory"):
- GET /api/inventory/products, GET /api/inventory/products/{id}
- POST /api/inventory/products (create), PATCH /api/inventory/products/{id}/stock { delta } for restocking
- GET /api/inventory/reservations/{orderId}

Check:
  run inventory-service, then in Kafka UI produce a ReserveInventoryCommand JSON to inventory.commands with header message-type (or run the order curl from step 4 with order-service also running)
  curl -s localhost:8082/api/inventory/products   (reserved_quantity increased)
  Kafka UI: inventory.replies has InventoryReserved
```

---

## Prompt 6: Payment service

```
STEP 6: Build payment-service.

Flyway (payment_db): messaging tables + V2__payments.sql:
  payment(id UUID PK, order_id UUID UNIQUE, customer_id UUID, amount NUMERIC(19,2), currency, status VARCHAR(20) COMPLETED|FAILED|REFUNDED, failure_reason, created_at)
  customer_wallet(customer_id UUID PK, balance NUMERIC(19,2), version BIGINT) with 2 seeded customers: 11111111-... balance 1000.00, 33333333-... balance 5.00 (to demo PAYMENT_FAILED).

Simulated payment gateway (PaymentGateway interface + FakePaymentGateway):
- Declines if wallet balance < amount (reason INSUFFICIENT_FUNDS) or amount > orderflow.payment.max-amount (default 5000, reason LIMIT_EXCEEDED). Declines are business failures: reply PaymentFailed, do NOT retry.
- Chaos mode: orderflow.payment.chaos.failure-rate (0.0 to 1.0, default 0) makes the gateway throw a PaymentProviderUnavailableException randomly. This is a TECHNICAL failure and must be retried (step 8).
- Expose PUT /api/payments/admin/chaos { failureRate } so I can turn chaos on at runtime during a demo.

Listener on payment.commands (group payment-service): ProcessPaymentCommand -> idempotency check -> if a payment for this order already exists, re-send the same reply (do not charge twice) -> otherwise debit wallet + save payment COMPLETED + outbox PaymentCompleted, or save FAILED + outbox PaymentFailed.

REST (/api/payments, @Tag "Payments"): GET /api/payments/{orderId}, GET /api/payments/wallets/{customerId}, PUT /api/payments/admin/chaos.

Check:
  curl -s localhost:8083/api/payments/wallets/11111111-1111-1111-1111-111111111111
  curl -s -X PUT localhost:8083/api/payments/admin/chaos -H "Content-Type: application/json" -d '{"failureRate":0.5}'
```

---

## Prompt 7: Wire the Saga end to end, with compensation and timeout

```
STEP 7: Complete OrderSagaOrchestrator in order-service. Use plan mode and draw the state machine in your plan before coding.

1. @KafkaListener on inventory.replies and payment.replies (group order-service). Each handler runs in one @Transactional method: idempotency check -> load order (404 => log and skip) -> apply transition -> record history row -> outbox the next message. Implement exactly the flow in CLAUDE.md "Saga design":
   InventoryReserved  -> INVENTORY_RESERVED, send ProcessPaymentCommand
   InventoryRejected  -> CANCELLED(OUT_OF_STOCK), send OrderCancelled
   PaymentCompleted   -> CONFIRMED, send OrderConfirmed
   PaymentFailed      -> set a compensating flag, send ReleaseInventoryCommand
   InventoryReleased  -> CANCELLED(PAYMENT_FAILED or TIMEOUT, from the flag), send OrderCancelled
   Out-of-order or late replies (e.g. PaymentCompleted for an order already CANCELLED by timeout) must not crash: log a WARN, and if money was taken for a cancelled order, publish a RefundPaymentCommand (add this command + handler in payment-service that sets status REFUNDED and credits the wallet). Explain this edge case in a comment; reviewers love it.
2. SagaTimeoutJob: @Scheduled every 30s, finds orders in PENDING or INVENTORY_RESERVED with updated_at older than orderflow.saga.timeout (default 2m), using FOR UPDATE SKIP LOCKED; PENDING -> cancel(TIMEOUT) + ReleaseInventoryCommand (safe even if nothing was reserved, because release is idempotent); INVENTORY_RESERVED -> same.
3. Add a "sagaStep" and "lastEventAt" to OrderResponse so the UI/curl shows progress.

Check (start Eureka, gateway and the 3 services):
  Happy path: POST an order via the gateway (localhost:8080/api/orders) for customer 1111... and an in-stock product; within ~2s GET shows CONFIRMED and stock/wallet changed.
  Out of stock: order the qty-0 product -> CANCELLED(OUT_OF_STOCK).
  Payment failed: customer 3333... -> CANCELLED(PAYMENT_FAILED) and the product's reserved quantity is back to what it was (compensation worked).
  Timeout: stop payment-service, place an order, wait 2+ minutes -> CANCELLED(TIMEOUT), stock released.
  GET /api/orders/{id}/history shows every transition.
```

---

## Prompt 8: Retries, dead letter topics and replay

```
STEP 8: Add resilient error handling to every listener (inventory, payment, order orchestrator, and later notification).

1. Use @RetryableTopic on each @KafkaListener:
   attempts = 4, backoff 1000ms multiplier 2.0 max 10000ms, topicSuffixingStrategy = SUFFIX_WITH_INDEX_VALUE, autoCreateTopics true with numPartitions 3, dltStrategy FAIL_ON_ERROR.
   exclude (non-retryable, straight to DLT): DeserializationException, MessageConversionException, MethodArgumentNotValidException-style validation errors, IllegalArgumentException, and a custom NonRetryableMessageException in messaging-support.
   Retryable: PaymentProviderUnavailableException, OptimisticLockingFailureException, TransientDataAccessException.
   Put the shared settings in one place (a RetryTopicConfiguration bean or a meta-annotation @SagaListener in messaging-support) instead of copy-pasting.
2. @DltHandler in each listener class -> DeadLetterService.save(...) including the original topic, exception class and message (from KafkaHeaders.DLT_* headers). Log at ERROR with correlation id.
3. Admin REST in each service (or a shared controller in messaging-support, enabled by property):
   GET  /api/<service>/admin/dead-letters
   POST /api/<service>/admin/dead-letters/{id}/replay   -> re-publish via outbox, mark replayedAt.
4. Make sure retries don't break idempotency: the idempotency row must be written in the same transaction as the business change, so a failed attempt rolls it back and the retry is processed.
5. Add a Micrometer counter orderflow.dlt.messages{service,topic} incremented by the DLT handler.

Check:
  curl -X PUT localhost:8080/api/payments/admin/chaos -H "Content-Type: application/json" -d '{"failureRate":0.7}'
  place 5 orders; in Kafka UI see payment.commands-retry-0/1/2 receive messages; most orders still end CONFIRMED.
  set failureRate 1.0, place 1 order -> message in payment.commands-dlt, listed in GET /api/payments/admin/dead-letters (the saga timeout will then cancel and compensate the order).
  set failureRate 0, place a new order, then replay a dead letter and explain in your reply what happens to its (already cancelled) order (the late-reply/refund path from step 7).
```

---

## Prompt 9: Notification service

```
STEP 9: Build notification-service.

- Flyway (notification_db): messaging tables + notification(id, order_id, type ORDER_CONFIRMED|ORDER_CANCELLED, recipient, subject, body, status SENT|FAILED, sent_at).
- Listener on order.events (group notification-service) with the same @RetryableTopic/DLT setup: idempotency check -> build a simple HTML email from a template (Thymeleaf or a text block; keep it simple) -> send with spring-boot-starter-mail to Mailpit (host from env MAIL_HOST default localhost, port 1025) -> save notification row.
  Mail server down = retryable (MailSendException). 
- REST (/api/notifications, @Tag "Notifications"): GET /api/notifications?orderId= and GET /api/notifications/{id}.

Check: place a happy-path order and a payment-failed order through the gateway, then open http://localhost:8025 and see both emails; GET localhost:8080/api/notifications?orderId=<id> returns the rows.
```

---

## Prompt 10: Observability (tracing, logs, health)

```
STEP 10: Add observability across all apps.

1. micrometer-tracing-bridge-otel + Zipkin reporter (use the Boot 4.2 way of exporting to Zipkin), management.tracing.sampling.probability=1.0 locally, ZIPKIN_URL env var. Enable observation on KafkaTemplate and listener containers (observationEnabled=true) so one trace spans gateway -> order-service -> Kafka -> inventory -> payment -> notification. Make sure the OutboxRelay continues the trace: store traceparent in the outbox row and restore it when publishing (explain how).
2. Log pattern in every app: time, level, service name, traceId, spanId, X-Correlation-Id, logger, message.
3. Actuator: expose health, info, metrics, prometheus; health groups liveness/readiness; Kafka and DB health included.
4. Custom metrics in order-service: orderflow.orders.created, orderflow.orders.confirmed, orderflow.orders.cancelled{reason}, and a Timer orderflow.saga.duration from creation to CONFIRMED/CANCELLED.

Check: place an order, open http://localhost:9411, search by service order-service and see one trace with spans in at least 4 services. curl localhost:8081/actuator/metrics/orderflow.orders.confirmed
```

---

## Prompt 11: Tests with Testcontainers

```
STEP 11: Add automated tests. Real Kafka and PostgreSQL via Testcontainers, no H2, no embedded Kafka, no mocked repositories.

1. In each service: src/test/java/.../TestcontainersConfiguration with @Bean @ServiceConnection for PostgreSQLContainer("postgres:17-alpine") and a KafkaContainer using image apache/kafka:4.4.0 (the org.testcontainers Kafka module class that supports apache/kafka). Use container reuse-friendly settings and a test profile that disables Eureka (eureka.client.enabled=false) and speeds up outbox polling (100ms) and retry backoff (100ms).
2. order-service ITs:
   - OrderControllerIT: create order -> 202 + PENDING; idempotency key returns the same order; validation errors return ProblemDetail 400; unknown id 404.
   - OrderSagaIT: act as inventory and payment by producing reply messages with a test KafkaTemplate; use Awaitility to assert transitions for: happy path, out of stock, payment failed (assert ReleaseInventoryCommand was published, then send InventoryReleased and assert CANCELLED), duplicate reply delivered twice is processed once, late PaymentCompleted after timeout triggers RefundPaymentCommand.
   - SagaTimeoutJobIT: set orderflow.saga.timeout=1s, call the job method directly.
3. inventory-service ITs: reserve success, insufficient stock rejects without changing any line (all-or-nothing), release is idempotent, concurrent reservations of the last items (run 10 reservations in parallel, assert stock never goes negative).
4. payment-service ITs: completed, insufficient funds, duplicate command does not charge twice, chaos rate 1.0 sends the message to payment.commands-dlt and stores a dead_letter row.
5. notification-service IT: use a GreenMail or Mailpit Testcontainer (GenericContainer axllent/mailpit) and assert the email was received.
6. messaging-support tests: OutboxRelay publishes and marks rows; two relays in parallel don't double publish (SKIP LOCKED).
7. Build: surefire for *Test, failsafe for *IT, JaCoCo report per module + an aggregate report module or the jacoco report-aggregate goal in the parent.

Check: ./mvnw verify   (Docker running; all green)
```

---

## Prompt 12: Dockerfiles + full Docker Compose + smoke test

```
STEP 12: Containerise everything.

1. One reusable multi-stage Dockerfile at repo root taking ARG MODULE:
   - build stage eclipse-temurin:21-jdk: copy mvnw, .mvn, all pom.xml files first and run ./mvnw -q dependency:go-offline (layer caching), then copy sources and ./mvnw -q -pl ${MODULE} -am package -DskipTests.
   - extract Spring Boot layers (java -Djarmode=tools -jar app.jar extract --layers --launcher) for smaller rebuilds.
   - runtime stage eclipse-temurin:21-jre-alpine, non-root user, -XX:MaxRAMPercentage=75, HEALTHCHECK with wget on /actuator/health.
2. .dockerignore.
3. docker-compose.yml: add discovery-server, api-gateway and the 4 services using build: { context: ., args: { MODULE: ... } }. Env vars for DB URL (each its own database), KAFKA_BOOTSTRAP=kafka:9092, EUREKA_URL, ZIPKIN_URL, MAIL_HOST=mailpit. depends_on with condition: service_healthy (kafka, postgres, discovery-server). mem_limit 512m per Java service. Only the gateway (8080), Eureka (8761), Kafka UI, Zipkin and Mailpit ports exposed to the host; services stay internal. Add a compose profile or a docker-compose.override.yml note for running services from the IDE instead.
4. scripts/smoke-test.sh (bash, uses curl + jq, exits non-zero on failure):
   wait until gateway health is UP and all 4 services are registered in Eureka (timeout 180s) -> place happy-path order -> poll until CONFIRMED (timeout 30s) -> place payment-failed order -> poll until CANCELLED with reason PAYMENT_FAILED -> check product reserved quantity is back -> check Mailpit API (http://localhost:8025/api/v1/messages) has 2 emails. Print a clear PASS/FAIL summary.
5. Makefile with up, down, logs, smoke, test targets (optional but nice).

Check:
  docker compose up --build -d
  ./scripts/smoke-test.sh     (PASS)
  docker compose down -v
```

---

## Prompt 13: GitHub Actions CI/CD

```
STEP 13: Create .github/workflows/ci.yml. Use the latest major versions of each action (check them).

Triggers: push to main, pull_request, workflow_dispatch. concurrency group per ref with cancel-in-progress.

Jobs:
1. build-and-test (ubuntu-latest): checkout, setup-java temurin 21 with cache maven, ./mvnw -B verify. Upload test reports (surefire + failsafe) and JaCoCo reports as artifacts with if: always(). Add a job summary line with test counts if easy.
2. e2e (needs build-and-test): docker compose up --build -d, run scripts/smoke-test.sh, on failure dump docker compose logs, always docker compose down -v.
3. publish-images (needs e2e, only on push to main): permissions packages: write, contents: read. docker/setup-buildx-action, docker/login-action to ghcr.io with GITHUB_TOKEN, matrix over the 6 app modules, docker/build-push-action with build-arg MODULE, tags ghcr.io/${{ github.repository_owner }}/orderflow-<module>:latest and :${{ github.sha }}, cache-from/to type=gha with a scope per module.

Also add .github/dependabot.yml for maven, docker and github-actions (weekly).

Check: push to a GitHub repo; the Actions tab shows all 3 jobs green; Packages tab shows 6 images.
```

---

## Prompt 14: README, Mermaid diagrams, docs, final review

```
STEP 14: Documentation and polish. This is what recruiters and interviewers read first; make it scannable.

README.md:
1. Title "OrderFlow" + tagline "Event-driven order processing with Spring Boot, Kafka and the Saga pattern" + badges (CI workflow, Java 21, Spring Boot 4.2, Kafka 4.4, License MIT). Use <YOUR_GITHUB_USERNAME> placeholders.
2. Demo section: placeholder for docs/demo.gif and screenshots (Kafka UI, Zipkin trace, Mailpit, Swagger).
3. Features list.
4. Architecture: Mermaid flowchart (client -> gateway -> services, Eureka, Kafka topics in the middle, each service with its own DB, Zipkin, Mailpit).
5. Saga: Mermaid sequenceDiagram for the happy path AND for payment failure with compensation; Mermaid stateDiagram-v2 of order statuses.
6. Reliability patterns, each with 2-3 lines and a link to the code: transactional outbox (with a small Mermaid diagram), idempotent consumer, retry topics + DLT + replay (Mermaid flowchart of main -> retry-0 -> retry-1 -> retry-2 -> dlt), saga timeout, late reply refund, idempotency key, partition key = orderId.
7. Orchestration vs choreography: a short comparison table and why orchestration was chosen.
8. Tech stack table.
9. Getting started: prerequisites, docker compose up --build, URLs table (Gateway Swagger, Eureka, Kafka UI, Zipkin, Mailpit), seeded product and customer UUIDs, and copy-paste curl commands for: happy path, out of stock, payment failed, chaos mode demo, viewing and replaying dead letters.
10. Running tests (./mvnw verify, Testcontainers needs Docker) and what's covered.
11. CI/CD description.
12. Project structure tree.
13. "What I would do next in production": Kafka with 3 brokers and replication factor 3, schema registry with Avro/Protobuf, Debezium CDC instead of polling outbox, Kubernetes + Helm, Resilience4j at the gateway, auth with OAuth2/Keycloak at the gateway, Prometheus + Grafana dashboards.
14. License MIT (create LICENSE).

docs/architecture.md and docs/saga.md: the same diagrams in more depth, plus an ER diagram (Mermaid erDiagram) per database, and a topic table (topic, producer, consumer, key, message types).

Final review: remove dead code, unused imports and the leftover ping endpoints, make sure every endpoint has Swagger annotations, run ./mvnw verify and the smoke test, then give me a short list of anything left to do.

Check: open README.md on GitHub (after push) and confirm all Mermaid diagrams render.
```

---

## After Claude Code finishes: publish

```bash
git branch -M main
git remote add origin https://github.com/<YOUR_GITHUB_USERNAME>/orderflow.git
git push -u origin main
```

Then:
1. Watch the Actions tab go green.
2. Record a 60-second demo (place orders, show Kafka UI, a Zipkin trace, the Mailpit inbox, chaos mode and DLT) and save it as `docs/demo.gif`. Pin the repo on your GitHub profile.
3. Hosting: Kafka + 6 Java services need about 4 GB RAM, which free tiers like Render cannot run. The Docker Compose demo + GIF + green CI is the normal way to show this kind of project. If you want it live, a free cloud VM with enough RAM (for example Oracle Cloud's Always Free ARM VM, if still offered) running `docker compose up -d` works.

## Resume bullets (pick one or two)

> Built OrderFlow, an event-driven order processing platform with 4 Spring Boot 4 microservices communicating over Apache Kafka, implementing an orchestrated Saga with compensating transactions, transactional outbox, idempotent consumers, non-blocking retries and dead-letter topics with replay.

> Added Spring Cloud Gateway and Eureka service discovery, end-to-end distributed tracing (Micrometer + Zipkin) across async Kafka hops, Testcontainers integration tests on real Kafka/PostgreSQL, and a GitHub Actions pipeline running Docker Compose end-to-end tests and publishing images to GHCR.

## Interview questions this project prepares you for

1. How do you keep data consistent across services without distributed transactions? (Saga + compensation)
2. What is the dual-write problem and how does the outbox solve it? Why `FOR UPDATE SKIP LOCKED`?
3. Kafka gives at-least-once delivery. How do you avoid charging a customer twice? (idempotent consumer + unique order_id on payment)
4. Blocking vs non-blocking retries; which errors should never be retried?
5. What do you do with messages in a DLT? (store, alert, inspect, replay)
6. Why use orderId as the message key?
7. What happens if payment-service is down for 10 minutes? (retries, then timeout + compensation, late reply refund)
8. Orchestration vs choreography: when would you choose each?
