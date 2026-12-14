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
