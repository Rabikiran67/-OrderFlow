# Shortcuts for the common commands. Run `make help` to list them.
.PHONY: help up down logs smoke test infra

help:            ## List the targets
	@grep -E '^[a-z]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-8s %s\n", $$1, $$2}'

up:              ## Build and start the whole stack (11 containers)
	docker compose up --build -d

infra:           ## Start only Kafka, PostgreSQL, Kafka UI, Zipkin and Mailpit (run the apps from the IDE)
	docker compose up -d kafka postgres kafka-ui zipkin mailpit

down:            ## Stop everything and delete the data volume
	docker compose down -v

logs:            ## Follow the logs of all containers
	docker compose logs -f

smoke:           ## Run the end-to-end smoke test against the running stack
	./scripts/smoke-test.sh

test:            ## Build and run all unit and integration tests (Docker required)
	./mvnw verify
