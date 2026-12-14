# OrderFlow — project instructions

Event-driven order processing: Spring Boot microservices talking through Apache Kafka, with an
orchestrated Saga (order-service), compensation, transactional outbox, idempotent consumers,
non-blocking retries + dead letter topics, an API Gateway and Eureka discovery.
The full spec is `docs/PLAN.md` (Prompt 0 = rules, Prompts 1–14 = build steps).

## Stack (exact versions)
- Java 21, Maven multi-module, Maven wrapper (`./mvnw`, Maven 3.9.16)
- Spring Boot 4.2.0 (modular starters: `spring-boot-starter-webmvc`, `-kafka`, `-flyway`, `-zipkin`, ...)
- Spring Cloud 2026.0.0 BOM: `spring-cloud-starter-gateway-server-webflux`, `spring-cloud-starter-netflix-eureka-{server,client}`
- Spring for Apache Kafka 4.2 (Boot-managed). Jackson 3 (`tools.jackson.*`) -> use `JacksonJsonSerializer`/`JacksonJsonDeserializer`
- Apache Kafka 4.4.0 KRaft (`apache/kafka:4.4.0`), PostgreSQL 17 (`postgres:17-alpine`) + Flyway. No H2, no embedded Kafka.
- springdoc-openapi 3.3.0 (webmvc-ui in services, webflux-ui in gateway)
- Tests: JUnit 5, Spring Boot Test, Testcontainers 2.x (`@ServiceConnection`), Awaitility
- Observability: Actuator, Micrometer Tracing via `spring-boot-starter-zipkin` (Brave bridge, W3C propagation), Prometheus
- No Lombok. Records for DTOs/events; plain classes for JPA entities.

## Modules (base package `com.orderflow.<module>`)
common-events (plain jar) · messaging-support (auto-config jar: outbox, idempotency, DLT, correlation id) ·
discovery-server :8761 · api-gateway :8080 · order-service :8081 (orders_db) · inventory-service :8082 (inventory_db) ·
payment-service :8083 (payment_db) · notification-service :8084 (notification_db)

## Saga (order-service orchestrates)
Statuses: PENDING -> INVENTORY_RESERVED -> CONFIRMED, or CANCELLED(reason).
Topics (key = orderId, 3 partitions): `inventory.commands`, `inventory.replies`, `payment.commands`,
`payment.replies`, `order.events`. Timeout job cancels + compensates stuck orders (`orderflow.saga.timeout`, 2m).

## Messaging rules
- Every message is a record implementing `SagaMessage` (eventId, orderId, occurredAt, type); type travels in the `message-type` header.
- Business code NEVER calls KafkaTemplate: it calls `OutboxPublisher.publish(...)` inside its transaction; `OutboxRelay` sends.
- Every listener is idempotent via `IdempotencyGuard` in the same transaction as the business change.
- Retries: one `RetryTopicConfiguration` in messaging-support (4 attempts, 1s x2, `-retry-0/1/2`, `-dlt`); a service opts in by
  listing its topics in `orderflow.retry.topics`. `DeadLetterHandler` stores dead letters; bad data goes straight to the DLT.
- Listeners are class-level `@KafkaListener` with one `@KafkaHandler` per type plus a default handler that throws
  `NonRetryableMessageException`.
- New Kafka message type: add a record in common-events and register it in `MessageTypes.ALL`.
- Correlation id (`X-Correlation-Id`): gateway -> MDC -> outbox row -> Kafka header -> listener MDC.

## Coding rules
- Controller -> Service -> Repository; controllers never touch repositories or entities (DTO records only).
- Constructor injection only. `@Valid` on all bodies. Errors as `ProblemDetail` via `@RestControllerAdvice`.
- Money `BigDecimal`/NUMERIC(19,2); time `Instant`/TIMESTAMPTZ; ids `UUID` generated in Java (extend `AssignedIdEntity`).
- `ddl-auto=validate`, `open-in-view=false`, schema only via Flyway. Avoid N+1 (fetch joins / entity graphs).
- Config under `orderflow:` bound to `@ConfigurationProperties` records; hosts/secrets from env vars with local defaults.
- Each service sets `orderflow.api.base-path` (mounts `/admin/dead-letters`) and `orderflow.api.description` (OpenAPI).
- Flyway: shared tables in messaging-support `db/messaging` (V1); service migrations start at V2.
- Every endpoint has `@Tag`/`@Operation`. Short comments only for non-obvious "why".

## Commands
- Build + all tests (Docker must be running): `./mvnw verify`
- One module: `./mvnw -pl order-service -am verify`
- Unit tests are `*Test` (surefire), integration tests are `*IT` (failsafe, Testcontainers, profile `test`).
- Coverage: `coverage-report/target/site/jacoco-aggregate/index.html` after `./mvnw verify`.
- Infra only: `make infra` (Kafka, Postgres, Kafka UI, Zipkin, Mailpit); full stack: `docker compose up --build -d` (or `make up`)
- End-to-end: `./scripts/smoke-test.sh`
- From the IDE, apps use Kafka at `localhost:29092` and Postgres at `localhost:5433` (orderflow/orderflow).

## Workflow
- One step of docs/PLAN.md at a time; run its check + `./mvnw verify`; one Conventional Commit per step.
- Never skip, delete or weaken a test to get green. Never push to a remote.
- Ambiguities/renamed artifacts: pick the standard Boot 4.2 option and record it under "Decisions" in README.md.
