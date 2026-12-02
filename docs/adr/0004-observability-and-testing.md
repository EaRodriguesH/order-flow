# ADR 0004: Observability and Test Strategy

## Status
Accepted

## Context
Tracing a single order across four asynchronous services requires consistent correlation and health visibility. At the same time, automated tests must verify real Kafka producer/consumer flows, HTTP contracts, and database migrations fast and deterministically in local development and GitHub Actions.

## Decision
1. **Observability**:
   - Every HTTP request passes through `CorrelationIdFilter`, sanitizing incoming `X-Correlation-Id` (or generating a UUID), echoing it in the response header, and populating SLF4J MDC (`correlationId`).
   - Kafka producers attach `X-Correlation-Id` as a record header; listeners restore it into MDC for the duration of message processing.
   - All four services expose Spring Boot Actuator endpoints (`/actuator/health`, `/actuator/info`, `/actuator/metrics`, `/actuator/prometheus`) plus custom Micrometer counters for domain outcomes, duplicates, outbox publish/failure, and DLT routing.
2. **Testing**:
   - Unit tests with JUnit 5 and Mockito for domain logic, outbox retry/backoff, and payment evaluation.
   - HTTP contract and validation tests with Spring Boot Test and REST Assured in `orders-api`.
   - Kafka integration tests with `spring-kafka-test` (`@EmbeddedKafka`) and H2 in PostgreSQL compatibility mode (`MODE=PostgreSQL`) running Flyway migrations, avoiding external container dependencies during `mvn verify`.

## Consequences
- `./mvnw -B clean verify` runs the full suite across all five modules in seconds on any machine with JDK 17+ and in GitHub Actions without requiring a Docker daemon.
- Real PostgreSQL + Apache Kafka (KRaft) end-to-end execution is provided via `docker compose up --build`.
