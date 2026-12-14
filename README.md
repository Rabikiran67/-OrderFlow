# OrderFlow

Event-driven order processing with Spring Boot, Kafka and the Saga pattern.

> Work in progress. The full plan is in [docs/PLAN.md](docs/PLAN.md).

## Start the local infrastructure

Prerequisites: Docker Desktop (6 GB RAM or more) and Java 21.

```bash
docker compose up -d        # Kafka (KRaft), PostgreSQL 17, Kafka UI, Zipkin, Mailpit
docker compose ps           # wait until kafka and postgres are "healthy"
./mvnw verify               # build all modules
```

| Tool | URL |
|---|---|
| Kafka UI | http://localhost:8090 |
| Zipkin | http://localhost:9411 |
| Mailpit | http://localhost:8025 |
| Kafka (from the host / IDE) | `localhost:29092` |
| PostgreSQL | `localhost:5433`, user/password `orderflow`/`orderflow` |

## Decisions

Choices made where the plan was ambiguous or did not fit this machine:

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
