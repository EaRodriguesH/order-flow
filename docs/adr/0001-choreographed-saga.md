# ADR 0001: Choreographed Saga over Apache Kafka

## Status
Accepted

## Context
Order creation spans four independent bounded contexts: order lifecycle (`orders-api`), payment authorization (`payment-service`), stock reservation (`inventory-service`), and customer/operational notifications (`notification-service`). Distributed two-phase commit (2PC) across services and databases introduces tight coupling and reduces availability.

## Decision
Use a **choreographed saga** over Apache Kafka with explicit domain event topics:
- `orders.created`: emitted by `orders-api` via transactional outbox.
- `payments.approved` and `payments.failed`: emitted by `payment-service`.
- `inventory.reserved`, `inventory.released`, and `inventory.reservation-failed`: emitted by `inventory-service`.

Compensating flow:
- When `payment-service` emits `PaymentFailed`, `inventory-service` releases the reserved stock and emits `InventoryReleased`, while `orders-api` transitions the order to `CANCELLED`.
- If `PaymentFailed` arrives at `inventory-service` before `OrderCreated` (out-of-order delivery across topics), `inventory-service` records a `CANCELLED_BEFORE_RESERVATION` marker so a late `OrderCreated` does not reserve stock for an already-cancelled order.
- When `inventory-service` emits `InventoryReservationFailed`, `orders-api` transitions the order to `CANCELLED`.

## Consequences
- Services stay decoupled and independently deployable with their own PostgreSQL databases.
- Eventual consistency is explicit and observable via `X-Correlation-Id` and status endpoints.
- Trade-off: choreography spreads workflow state across services, so clear topic naming, correlation IDs, and idempotent handlers are mandatory.
