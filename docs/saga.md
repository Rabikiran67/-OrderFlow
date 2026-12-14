# The order saga

order-service orchestrates the saga in
[`OrderSagaOrchestrator`](../order-service/src/main/java/com/orderflow/order/saga/OrderSagaOrchestrator.java). It
reacts to the replies of inventory-service and payment-service. Each reply is handled in one database transaction:

1. **de-duplicate**: `IdempotencyGuard.firstTime(eventId, "order-service")`. A duplicate is logged and skipped.
2. **load** the order; an unknown order id is logged at WARN and skipped.
3. **transition**: a method on the `Order` aggregate. Illegal transitions throw, and every change writes an
   `order_status_history` row.
4. **next step**: the next command or event goes to the outbox.

## State machine

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PENDING: POST /api/orders<br/>outbox ReserveInventoryCommand
    PENDING --> INVENTORY_RESERVED: InventoryReserved<br/>outbox ProcessPaymentCommand
    PENDING --> CANCELLED: InventoryRejected<br/>reason OUT_OF_STOCK
    INVENTORY_RESERVED --> CONFIRMED: PaymentCompleted<br/>outbox OrderConfirmed
    INVENTORY_RESERVED --> RELEASING: PaymentFailed<br/>outbox ReleaseInventoryCommand
    RELEASING --> CANCELLED: InventoryReleased<br/>reason PAYMENT_FAILED
    PENDING --> CANCELLED: timeout<br/>reason TIMEOUT
    INVENTORY_RESERVED --> CANCELLED: timeout<br/>reason TIMEOUT
    RELEASING --> CANCELLED: timeout<br/>reason PAYMENT_FAILED
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

`RELEASING` is not a separate status in the database: it is `INVENTORY_RESERVED` with `compensation_reason` set. The API
shows it as `sagaStep = RELEASING_INVENTORY`. Every cancellation publishes `OrderCancelled`, and every timeout also
publishes `ReleaseInventoryCommand`.

| Status | `sagaStep` in the API | Waiting for |
|---|---|---|
| `PENDING` | `RESERVING_INVENTORY` | inventory-service |
| `INVENTORY_RESERVED` | `PROCESSING_PAYMENT` | payment-service |
| `INVENTORY_RESERVED` + compensation | `RELEASING_INVENTORY` | inventory-service (release) |
| `CONFIRMED` | `COMPLETED` | nothing |
| `CANCELLED` | `CANCELLED` | nothing |

## Happy path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as api-gateway
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service
    C->>G: POST /api/orders
    G->>O: + X-Correlation-Id
    O->>O: save PENDING + outbox (one transaction)
    O-->>C: 202 Accepted + Location
    O-)I: ReserveInventoryCommand
    I->>I: reserve every line (optimistic locking)
    I-)O: InventoryReserved
    O-)P: ProcessPaymentCommand
    P->>P: debit wallet, payment COMPLETED
    P-)O: PaymentCompleted
    O->>O: CONFIRMED
    O-)N: OrderConfirmed
    N->>N: send email, store notification
```

## Compensation (payment declined)

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service
    O-)P: ProcessPaymentCommand
    P->>P: balance too low, payment FAILED
    P-)O: PaymentFailed(INSUFFICIENT_FUNDS)
    O->>O: start compensation (status stays INVENTORY_RESERVED)
    O-)I: ReleaseInventoryCommand
    I->>I: stock back to available, reservation RELEASED
    I-)O: InventoryReleased
    O->>O: CANCELLED(PAYMENT_FAILED)
    O-)N: OrderCancelled
```

The order is cancelled only **after** the stock is back. If it were cancelled first and the release then got lost, the
system would show a cancelled order with stock still held.

## Timeout and late replies

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant J as SagaTimeoutJob
    participant I as inventory-service
    participant P as payment-service (down)
    O-)P: ProcessPaymentCommand (waits in Kafka)
    Note over P: payment-service is down
    J->>O: every 30s: orders not updated for 2 min (FOR UPDATE SKIP LOCKED)
    O->>O: CANCELLED(TIMEOUT)
    O-)I: ReleaseInventoryCommand
    O-)O: OrderCancelled, email sent
    Note over P: payment-service comes back
    P->>P: processes the old command, charges the wallet
    P-)O: PaymentCompleted
    O->>O: order is CANCELLED: money was taken for nothing
    O-)P: RefundPaymentCommand
    P->>P: payment REFUNDED, wallet credited
```

How each reply is handled when it arrives at an unexpected moment:

| Reply | Order is | Action |
|---|---|---|
| any | unknown | WARN, skip |
| any (same `eventId` again) | anything | skipped by the idempotency guard |
| `InventoryReserved` | `CANCELLED` (timed out) | WARN, ignore: the release sent at timeout is behind the reservation on the same partition, so the stock comes back |
| `InventoryRejected` | not `PENDING` | WARN, ignore |
| `PaymentCompleted` | `CANCELLED` | **send `RefundPaymentCommand`** (the customer was charged for a cancelled order) |
| `PaymentCompleted` | `CONFIRMED` | WARN, ignore (already confirmed) |
| `PaymentFailed` | not `INVENTORY_RESERVED`, or already compensating | WARN, ignore (no money was taken) |
| `InventoryReleased` | not compensating (e.g. cancelled by timeout) | WARN, ignore: the release confirms what the timeout already decided |

## Why these guarantees hold

- **No lost messages:** the outbox row commits with the business change; the relay retries until Kafka acknowledges.
- **No double processing:** `processed_message (event_id, consumer)` is written in the same transaction as the change.
  If the change rolls back, so does the marker, and the retried message is processed.
- **No double charge:** idempotency guard, plus `payment.order_id` is `UNIQUE`, plus a repeated command for an already
  charged order only re-sends the original reply.
- **No overselling:** optimistic locking on `product.version` plus `CHECK (available_quantity >= 0)`.
- **Per-order ordering:** all messages are keyed by `orderId`, and the relay stops a batch at the first failed send
  instead of skipping ahead.
- **Every saga ends:** the timeout job cancels and compensates any order that stops moving.
