# ADR 0002: Transactional Outbox in orders-api

## Status
Accepted

## Context
Writing an order to PostgreSQL and publishing `OrderCreated` directly to Kafka in the same request handler suffers from the dual-write problem: the database commit can succeed while Kafka is unavailable (losing the event), or Kafka can receive the message before a database rollback (publishing a ghost order).

## Decision
Persist the `OrderEntity` and an `OutboxEventEntity` (`PENDING`) in the same local `@Transactional` boundary inside `orders-api`. A scheduled `OutboxPublisher` polls pending records, publishes them synchronously to Kafka with the order ID as key and `X-Correlation-Id` as header, and marks them `PUBLISHED`.

Transient broker failures trigger exponential backoff up to a configurable `max-attempts`, after which the event is marked `FAILED` and counted via the `orderflow.outbox.failed` metric for operational inspection.

## Consequences
- An `OrderCreated` event is never emitted if the order transaction rolls back.
- Delivery is at-least-once: if the publisher crashes after Kafka acknowledges but before updating the outbox row, the event may be redelivered, which downstream consumers handle via idempotency (ADR 0003).
- Slight publishing latency bounded by `orderflow.outbox.poll-interval-ms` (default 1 second).
