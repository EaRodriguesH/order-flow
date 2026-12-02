# order-flow

Plataforma de pedidos orientada a eventos com 4 microsserviços Java 17 + Spring Boot conversando via Apache Kafka, com saga coreografada, padrão Transactional Outbox, idempotência, retry com Dead Letter Topic (DLT) e observabilidade (Correlation ID, Actuator e métricas Prometheus).

> **English summary:** Event-driven order processing platform built with Java 17, Spring Boot, Spring Kafka, PostgreSQL, Flyway, Maven, and Docker Compose. Four independent services (`orders-api`, `payment-service`, `inventory-service`, `notification-service`) collaborate through a choreographed Kafka saga with transactional outbox, consumer/HTTP idempotency, retries + DLT, correlation IDs, and Micrometer/Actuator observability.

---

## Arquitetura

```mermaid
flowchart LR
    Client([Cliente REST]) -->|POST /api/v1/orders| OrdersAPI[orders-api :8081]
    OrdersAPI -->|TX: Order + Outbox| OrdersDB[(PostgreSQL\norders_db)]
    OrdersAPI -->|OutboxPublisher\norders.created| Kafka[(Apache Kafka)]

    Kafka -->|orders.created| PaymentSvc[payment-service :8082]
    PaymentSvc --> PaymentsDB[(PostgreSQL\npayments_db)]
    PaymentSvc -->|payments.approved\npayments.failed\npayments.refunded| Kafka

    Kafka -->|orders.created\npayments.approved\npayments.failed| InventorySvc[inventory-service :8083]
    InventorySvc --> InventoryDB[(PostgreSQL\ninventory_db)]
    InventorySvc -->|inventory.reserved\ninventory.released\ninventory.reservation-failed| Kafka

    Kafka -->|inventory.reservation-failed| PaymentSvc
    Kafka -->|payments.approved\npayments.failed\ninventory.reservation-failed| OrdersAPI
    Kafka -->|payments.approved\npayments.failed\npayments.refunded\ninventory.released\ninventory.reservation-failed| NotificationSvc[notification-service :8084]
    NotificationSvc --> NotificationsDB[(PostgreSQL\nnotifications_db)]

    Kafka -.->|falha após retries\nou payload inválido| DLT[[*.dlt\nDead Letter Topics]]
```

### Serviços e portas

| Serviço | Porta | Banco (PostgreSQL) | Responsabilidade |
| --- | --- | --- | --- |
| `orders-api` | `8081` | `orders_db` | Recebe pedidos REST (`Idempotency-Key`), grava pedido + outbox na mesma transação, publica `OrderCreated` e atualiza status (`PENDING` -> `PAID` / `CANCELLED`). |
| `payment-service` | `8082` | `payments_db` | Consome `orders.created`, simula cobrança determinística e publica `PaymentApproved` ou `PaymentFailed`. |
| `inventory-service` | `8083` | `inventory_db` | Reserva estoque ao receber `OrderCreated`, confirma em `PaymentApproved` e libera estoque (compensação) em `PaymentFailed` publicando `InventoryReleased`. |
| `notification-service` | `8084` | `notifications_db` | Consome os eventos finais da saga e registra notificações auditáveis no banco. |

---

## Garantias técnicas implementadas

- **Saga coreografada com compensação bidirecional**:
  - Pagamento recusado dispara `PaymentFailed` -> `inventory-service` libera o estoque reservado e emite `InventoryReleased`; `orders-api` marca o pedido como `CANCELLED`.
  - Falha de reserva de estoque dispara `InventoryReservationFailed` -> `orders-api` cancela o pedido e `payment-service` estorna eventual pagamento já aprovado (`REFUNDED`) publicando `PaymentRefunded`.
  - Trata entrega fora de ordem de forma simétrica (`PaymentFailed` ou `PaymentApproved` chegando antes de `OrderCreated` no `inventory-service`).
- **Transactional Outbox**: `orders-api` grava o pedido e o evento na tabela `outbox_events` dentro da mesma transação; se o pedido falhar/sofrer rollback, nenhum evento sai para o Kafka. O `OutboxPublisher` aplica backoff exponencial em falhas de broker.
- **Idempotência**:
  - Consumidores Kafka: tabela `processed_events` (`event_id` PK) na mesma transação da regra de negócio + constraints únicas de domínio (`payments.order_id`, `inventory_reservations.order_id`, `notifications.event_id`).
  - API REST: cabeçalho opcional `Idempotency-Key` no `POST /api/v1/orders` (repetição com mesmo corpo devolve `200 OK` + `X-Idempotent-Replay: true`; mesma chave com corpo diferente devolve `409 Conflict` em `ProblemDetail`).
- **Retry e Dead Letter Topic (DLT)**: `DefaultErrorHandler` com `FixedBackOff` e `DeadLetterPublishingRecoverer` roteando falhas esgotadas ou mensagens inválidas para `<topico>.dlt`.
- **Observabilidade**:
  - Propagação de `X-Correlation-Id` (HTTP -> Outbox -> Header Kafka -> MDC de todos os serviços), com sanitização contra caracteres de controle.
  - Spring Boot Actuator (`/actuator/health`, `/actuator/info`, `/actuator/metrics`, `/actuator/prometheus`) e contadores Micrometer (`orderflow.orders.*`, `orderflow.payments.*`, `orderflow.inventory.*`, `orderflow.notifications.*`, `orderflow.outbox.*`, `orderflow.events.duplicate`, `orderflow.events.dlt`).
- **Valores monetários**: sempre em centavos inteiros (`long`), evitando imprecisão de ponto flutuante.

---

## Roteiro para rodar em 2 minutos

### Pré-requisitos
- Docker + Docker Compose (para subir a stack completa)
- Java 17+ (apenas para rodar os testes localmente com o Maven Wrapper)

### 1. Subir a stack completa (PostgreSQL, Kafka KRaft e os 4 serviços)

```bash
docker compose up -d --build
```

Aguarde os health checks ficarem `UP` (cerca de 30–60s no primeiro build):

```bash
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
curl http://localhost:8083/actuator/health
curl http://localhost:8084/actuator/health
```

SKUs pré-carregados no estoque (`inventory-service`): `SKU-KEYBOARD` (50), `SKU-MOUSE` (100), `SKU-MONITOR` (25), `SKU-HEADSET` (40).

### 2. Fluxo feliz (pedido aprovado)

```bash
curl -s -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-happy-001" \
  -H "Idempotency-Key: order-happy-001" \
  -d '{
    "customerId": "customer-001",
    "items": [
      { "sku": "SKU-KEYBOARD", "quantity": 2, "unitPriceCents": 15000 }
    ]
  }'
```

Após ~2 segundos, consulte o pedido (status `PAID`), o estoque (`SKU-KEYBOARD` com `availableQuantity: 48`, `reservedQuantity: 0`) e as notificações (`ORDER_PAID`):

```bash
curl -s http://localhost:8081/api/v1/orders/<ORDER_ID>
curl -s http://localhost:8083/api/v1/inventory/SKU-KEYBOARD
curl -s http://localhost:8084/api/v1/notifications/order/<ORDER_ID>
```

Repetir o mesmo `POST` com a mesma `Idempotency-Key: order-happy-001` e o mesmo corpo devolve `200 OK`, header `X-Idempotent-Replay: true` e o mesmo `id`, sem duplicar o pedido nem o estoque:

```bash
curl -s -i -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-happy-001" \
  -H "Idempotency-Key: order-happy-001" \
  -d '{
    "customerId": "customer-001",
    "items": [
      { "sku": "SKU-KEYBOARD", "quantity": 2, "unitPriceCents": 15000 }
    ]
  }'
```

### 3. Fluxo de compensação (pagamento recusado libera estoque e cancela pedido)

Regras determinísticas de simulação no `payment-service`:
- `customerId` começando com `decline-` ou total acima de `100000` centavos (US$ 1.000,00) -> `PaymentFailed`.
- `customerId` começando com `error-` -> lança erro transitório (exercita Retry + envio ao `orders.created.dlt`).

```bash
curl -s -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-fail-001" \
  -d '{
    "customerId": "decline-001",
    "items": [
      { "sku": "SKU-MOUSE", "quantity": 3, "unitPriceCents": 5000 }
    ]
  }'
```

Após ~2 segundos:
- `GET http://localhost:8081/api/v1/orders/<ORDER_ID>` retorna `status: "CANCELLED"` e `cancellationReason: "PAYMENT_DECLINED"`.
- `GET http://localhost:8083/api/v1/inventory/SKU-MOUSE` mantém `availableQuantity: 100` e `reservedQuantity: 0` (reserva liberada em `RELEASED`, ou bloqueada em `CANCELLED_BEFORE_RESERVATION` caso a recusa chegue antes da reserva).
- `GET http://localhost:8084/api/v1/notifications/order/<ORDER_ID>` lista `PAYMENT_FAILED` (e `INVENTORY_RELEASED` quando a reserva já havia ocorrido antes da recusa).

### 4. Encerrar

```bash
docker compose down -v
```

---

## Rodar a suíte de testes

A suíte executa testes unitários (JUnit 5 + Mockito), testes REST (Spring Boot Test + REST Assured) e testes de integração Kafka (`spring-kafka-test`), sem precisar de Docker.

> Os testes de integração automatizados rodam em H2 em modo PostgreSQL e com Kafka embutido (`@EmbeddedKafka`); a saga completa com PostgreSQL 16 e Apache Kafka reais foi validada ponta a ponta com `docker compose`.

```bash
# Linux / macOS
./mvnw -B clean verify

# Windows PowerShell
.\mvnw.cmd -B clean verify
```

---

## Decisões arquiteturais (ADRs)

- [ADR 0001 — Choreographed Saga over Apache Kafka](docs/adr/0001-choreographed-saga.md)
- [ADR 0002 — Transactional Outbox in orders-api](docs/adr/0002-transactional-outbox.md)
- [ADR 0003 — Consumer Idempotency, Retry and Dead Letter Topics](docs/adr/0003-idempotency-and-dlt.md)
- [ADR 0004 — Observability and Test Strategy](docs/adr/0004-observability-and-testing.md)

---

## Escopo e limitações conhecidas

- **Simulação de pagamento**: o `payment-service` usa regras determinísticas locais (`decline-`, limite de valor e `error-`) sem integração com adquirente externo.
- **Notificações**: o `notification-service` persiste as notificações no PostgreSQL e as expõe via REST; não envia e-mail nem SMS reais.
- **Autenticação e endpoints abertos**: endpoints REST (incluindo `POST /api/v1/inventory`) e `/actuator/health` (`show-details: always`) são abertos para facilitar a demonstração local; em ambiente real exigiriam autenticação, autorização e TLS.
- **Listagens sem paginação**: `GET /api/v1/orders`, `/api/v1/inventory` e `/api/v1/notifications` retornam a lista completa (suficiente para demonstração local).
- **Outbox e eventos derivados**: o Transactional Outbox completo está no `orders-api` (eventos em `FAILED` exigem intervenção operacional e não possuem endpoint de reprocessamento manual); `payment-service` e `inventory-service` publicam sincronamente usando `eventId` determinístico (`UUID.nameUUIDFromBytes(orderId:eventType)`) para garantir deduplicação segura em retries (ver ADR 0002).

---

## Licença

MIT — veja [LICENSE](LICENSE).
