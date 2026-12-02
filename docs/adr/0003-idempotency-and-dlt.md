# ADR 0003: Consumer Idempotency, Retry and Dead Letter Topics

## Status
Accepted

## Context
Kafka at-least-once delivery and outbox retries mean any consumer can receive the same event more than once. In addition, malformed payloads or transient downstream errors must not stall partition consumption indefinitely.

## Decision
1. **Consumer Idempotency**: Every service maintains a `processed_events` table keyed by `event_id` (UUID). Recording the event ID runs inside the same database transaction as the business state mutation. Duplicate deliveries hit the primary-key check (or unique constraint under concurrency), increment `orderflow.events.duplicate`, and return without side effects. Domain-level unique constraints (`payments.order_id`, `inventory_reservations.order_id`, `notifications.event_id`) provide a second layer of protection.
2. **HTTP Idempotency**: `POST /api/v1/orders` supports an optional `Idempotency-Key` header paired with a SHA-256 hash of the request payload. Repeating the same key with the same payload returns `200 OK` (`X-Idempotent-Replay: true`) with the original order; reusing the key with a different payload returns `409 Conflict` (`ProblemDetail`).
3. **Retry and DLT**: Each Kafka listener container uses `DefaultErrorHandler` with a configurable `FixedBackOff` and `DeadLetterPublishingRecoverer` targeting `<topic>.dlt`. Non-retryable payload errors (`IllegalArgumentException`) route straight to the DLT without wasting retry attempts, incrementing `orderflow.events.dlt`.

## Consequences
- Duplicate events never cause double charges, double stock reservations/releases, or duplicate notifications.
- Poison pills are isolated in `<topic>.dlt` with original failure headers while healthy traffic continues flowing.
