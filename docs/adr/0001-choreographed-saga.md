# ADR 0001: Choreographed Saga over Apache Kafka

## Status
Accepted

## Context
Order creation spans four independent bounded contexts: order lifecycle (`orders-api`), payment authorization (`payment-service`), stock reservation (`inventory-service`), and customer/operational notifications (`notification-service`). Distributed two-phase commit (2PC) across services and databases introduces tight coupling and reduces availability.

## Decision
Use a **choreographed saga** over Apache Kafka with explicit domain event topics:
- `orders.created`: emitted by `orders-api` via transactional outbox.
- `payments.approved`, `payments.failed`, and `payments.refunded`: emitted by `payment-service`.
- `inventory.reserved`, `inventory.released`, and `inventory.reservation-failed`: emitted by `inventory-service`.

Compensating and out-of-order flows:
- When `payment-service` emits `PaymentFailed`, `inventory-service` releases the reserved stock and emits `InventoryReleased`, while `orders-api` transitions the order to `CANCELLED`.
- When `inventory-service` emits `InventoryReservationFailed`, `orders-api` transitions the order to `CANCELLED` and `payment-service` compensates any already-approved payment by marking it `REFUNDED` and emitting `PaymentRefunded` (recorded by `notification-service`). If `InventoryReservationFailed` arrives at `payment-service` before `OrderCreated`, `payment-service` records a `CANCELLED_BEFORE_PAYMENT` marker so a late `OrderCreated` does not charge the customer or emit `PaymentApproved`.
- If `PaymentFailed` arrives at `inventory-service` before `OrderCreated` (out-of-order delivery across topics), `inventory-service` records a `CANCELLED_BEFORE_RESERVATION` marker so a late `OrderCreated` does not reserve stock for an already-cancelled order.
- Symmetrically, if `PaymentApproved` arrives at `inventory-service` before `OrderCreated`, `inventory-service` records a `PAYMENT_APPROVED_BEFORE_RESERVATION` marker; when `OrderCreated` arrives, stock is reserved and immediately confirmed (`CONFIRMED`) so `reservedQuantity` never stays locked. If stock is insufficient at that point, `InventoryReservationFailed` is emitted and `payment-service` refunds the payment.

## Consequences
- Services stay decoupled and independently deployable with their own PostgreSQL databases.
- Eventual consistency is explicit and observable via `X-Correlation-Id` and status endpoints.
- Both payment-failure and inventory-failure paths have explicit compensation, and out-of-order arrival between `orders.created` and `payments.*` is handled symmetrically.
