# ADR 0002: Transactional Outbox in orders-api and Deterministic Event IDs

## Status
Accepted

## Context
Writing an order to PostgreSQL and publishing `OrderCreated` directly to Kafka in the same request handler suffers from the dual-write problem: the database commit can succeed while Kafka is unavailable (losing the event), or Kafka can receive the message before a database rollback (publishing a ghost order).

Downstream services (`payment-service` and `inventory-service`) also persist state and emit derived Kafka events while consuming upstream messages. If a database commit fails after Kafka accepts a published message and the consumer retries, generating a fresh random `eventId` on each retry would bypass downstream `processed_events` deduplication.

## Decision
1. **Transactional Outbox in `orders-api`**: Persist `OrderEntity` and `OutboxEventEntity` (`PENDING`) in the same local transaction inside `orders-api`. A scheduled `OutboxPublisher` polls pending records, publishes them synchronously to Kafka with the order ID as key and `X-Correlation-Id` as header, and marks them `PUBLISHED`. Transient broker failures trigger exponential backoff up to `max-attempts`, after which the event is marked `FAILED` and counted via `orderflow.outbox.failed`.
2. **Deterministic Event IDs in `payment-service` and `inventory-service`**: To keep the platform focused without duplicating outbox relay infrastructure across every consumer, `payment-service` and `inventory-service` publish synchronously after local persistence using deterministic UUIDv3 event IDs (`DeterministicEventIds.forOrder(orderId, eventType)`). If a commit fails after `send` and the listener retries, the re-emitted event carries the exact same `eventId`, so downstream `processed_events` deduplication recognizes and ignores the duplicate safely.

## Consequences
- An `OrderCreated` event is never emitted if the order transaction rolls back.
- Delivery is at-least-once and idempotent end-to-end across retries.
- Trade-off: `payment-service` and `inventory-service` rely on Kafka consumer retries plus deterministic event IDs rather than their own outbox tables; moving them to full outbox relays later is localized to each service without changing event contracts.
