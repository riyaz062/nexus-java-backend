# Nexus | Distributed orders, payments and the Time Travel Debugger

**Architecture decision record and implementation contract** · Java 21 · Spring Boot 3 · PostgreSQL · Kafka · React

An order is accepted when Order commits its first event, status, idempotency response, deadline and outgoing reservation command. The customer receives **202 Accepted** and a status URL. Confirmation requires durable stock allocation and a successful debit. A cancellation requires positive evidence that no stock or money remains reserved or charged. An unavailable participant can delay completion indefinitely. The UI must show that uncertainty.

**Scope.** One tenant per request, one currency per order, integer minor units, one prepaid wallet and one merchant per checkout. Seeded products and balances make the whole payment path runnable locally. Payment moves real ledger balances inside Nexus. There is no external card processor, shipping, partial fulfillment, tax engine or post-confirmation return workflow. A separate returns saga would be needed after confirmation. The 120 ms objective covers acceptance at the gateway, including the Order commit. Measure finality separately, targeting p95 below 2 s in healthy steady state.

## The 60-second demonstration

| Clock | What the audience sees | Evidence |
|---|---|---|
| 0–10 s | Open a seeded wallet with 5,000 cents and three units of SKU BLUE. Arm Payment to exit just after its next debit commit, before publishing. | One replica, restart policy enabled, clean demo tenant |
| 10–20 s | Buy two units at 1,250 cents. Click submit twice with the same key. | Same order ID, one hold, Payment offline, Order waiting |
| 20–35 s | Watch Payment restart and publish the saved result. | One debit transaction with two entries, 2,500 cents left, one unit free, order confirmed |
| 35–50 s | Scrub back to stock held. Inject a debit timeout with the debit committed and its reply lost. | The simulated branch reverses the debit, releases stock and ends cancelled |
| 50–60 s | Compare actual and simulated balances, open the trace and audit panel. | Live balance remains 2,500, simulated balance 5,000, currency imbalance zero |

Pre-warm images, seed data and open the dashboard before recording. Use a clearly labeled demo deadline of 35 s for debit so a brief restart succeeds. If restart exceeds it, show the actual reversal path. Never fabricate a successful trace.

## 1. Service architecture

```mermaid
flowchart LR
  UI["React • checkout and debugger"] -->|HTTPS and SSE| G["Spring Cloud Gateway"]
  ID["OIDC issuer"] -->|JWKS| G
  G --> O["Order • orchestrator"]
  G --> I[Inventory]
  G --> P[Payment]
  G --> N[Notification]
  G --> R[Replay]
  G --> RD[(Redis • limits and leases)]
  I --> RD
  O --> OD[(Order PostgreSQL)]
  I --> IDB[(Inventory PostgreSQL)]
  P --> PD[(Payment PostgreSQL)]
  N --> ND[(Notification PostgreSQL)]
  R --> RDB[(Replay PostgreSQL)]
  subgraph K["Kafka • nexus.*.v1"]
    IC[inventory.commands]
    IE[inventory.events]
    PC[payment.commands]
    PE[payment.events]
    OE[order.events]
    NE[notification.events]
    DL["source topic + group DLTs"]
  end
  O --> IC --> I --> IE --> O
  O --> PC --> P --> PE --> O
  O --> OE --> N --> NE --> R
  OE --> R
  IC & IE & PC & PE --> R
  K -. quarantine .-> DL
  R -. history and demo controls .-> O & I & P & N
  S["All services"] --> OT[OpenTelemetry Collector] --> T[Tempo]
  S --> M[Prometheus]
  T & M --> GF[Grafana]
```

Each database has a distinct owner, migration role and application role. No cross-database joins, shared entity classes or direct reads of another service's tables. Compose can host five logical databases on one server, which creates a shared failure domain. Gateway is stateless. Replay and observability can disappear without preventing checkout.

| Boundary | Sole authority | Explicit limits |
|---|---|---|
| Gateway | JWT validation, identity propagation, request budgets, routing, SSE streaming | No business retries or order state |
| Order | Trusted price book, order stream, customer access, state machine, timers and compensation decisions | Never infers a debit from elapsed time |
| Inventory | Stock supply, multi-line holds, allocation and release | Redis only reduces contention |
| Payment | Wallets, funds in escrow, refunds, journal and reconciliation | No stock decisions or public debit API |
| Notification | Durable in-app receipt for each terminal order | Delivery failure cannot undo a sale |
| Replay | Causal timeline index, pure simulation, operator audit and demo controls | Cannot publish to business topics or write business data |

HTTPS fits short reads, acceptance and explicit operator actions. Kafka decouples checkout from participant availability and absorbs bursts. All business writes after acceptance run locally in response to commands, results or durable timers. SSE suits a server-driven timeline with occasional HTTP controls. No checkout thread waits for another service. Order snapshots trusted prices locally so later catalog changes cannot change a replay.

## 2. Storage contract

The following PostgreSQL DDL is organized by migration target. Use UTC, application-generated UUIDs, tenant-scoped authorization and globally unique resource IDs. Bound quantities to 1–100 per line, at most 20 distinct lines, and totals to 10^12 minor units. Validate using checked arithmetic. Use decimal strings for monetary values on the wire. The order stream is authoritative for saga state. Inventory and Payment persist immutable local facts alongside transactionally maintained stock and balance tables. The immutable journal is authoritative for money. Redis, Kafka retention and the debugger index are never recovery authorities.

### Common migration in each of the five databases

```sql
CREATE TABLE api_key_result (
  tenant_id uuid NOT NULL, principal text NOT NULL, operation text NOT NULL,
  request_key varchar(128) NOT NULL, request_hash bytea NOT NULL,
  status smallint NOT NULL CHECK (status BETWEEN 200 AND 499),
  body jsonb NOT NULL, headers jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id,principal,operation,request_key)
);
CREATE INDEX api_key_age ON api_key_result(created_at);

CREATE TABLE inbox (
  handler text NOT NULL, message_id uuid NOT NULL,
  topic text NOT NULL, part int NOT NULL, kafka_offset bigint NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(handler,message_id), UNIQUE(handler,topic,part,kafka_offset)
);
CREATE INDEX inbox_age ON inbox(applied_at);

CREATE TABLE quarantine (
  handler text NOT NULL, topic text NOT NULL, part int NOT NULL,
  kafka_offset bigint NOT NULL, raw_value bytea NOT NULL, raw_key bytea,
  headers jsonb NOT NULL, error_code text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
  redriven_at timestamptz, PRIMARY KEY(handler,topic,part,kafka_offset)
);
CREATE INDEX quarantine_open ON quarantine(created_at) WHERE redriven_at IS NULL;
```

### Additional common migration in Order, Inventory, Payment and Notification

```sql
CREATE TABLE stream_head (
  kind text NOT NULL, aggregate_id uuid NOT NULL, tenant_id uuid NOT NULL,
  version bigint NOT NULL DEFAULT 0 CHECK(version >= 0),
  PRIMARY KEY(kind,aggregate_id)
);
CREATE TABLE domain_event (
  event_id uuid PRIMARY KEY, tenant_id uuid NOT NULL,
  kind text NOT NULL, aggregate_id uuid NOT NULL, seq bigint NOT NULL CHECK(seq > 0),
  order_id uuid, event_type text NOT NULL, schema_version int NOT NULL CHECK(schema_version > 0),
  occurred_at timestamptz NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  cause_id uuid NOT NULL, traceparent text NOT NULL, policy_version text NOT NULL,
  payload jsonb NOT NULL, UNIQUE(kind,aggregate_id,seq),
  FOREIGN KEY(kind,aggregate_id) REFERENCES stream_head
);
CREATE INDEX event_order ON domain_event(tenant_id,order_id,recorded_at,event_id);
CREATE TABLE outbox (
  message_id uuid PRIMARY KEY, event_id uuid NOT NULL REFERENCES domain_event,
  topic text NOT NULL, partition_key text NOT NULL, ordinal int NOT NULL,
  envelope jsonb NOT NULL, queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  available_at timestamptz NOT NULL DEFAULT now(), attempts int NOT NULL DEFAULT 0,
  published_at timestamptz, UNIQUE(event_id,ordinal)
);
CREATE INDEX outbox_ready ON outbox(available_at,queued_at) WHERE published_at IS NULL;
CREATE INDEX outbox_stream ON outbox(topic,partition_key,queued_at) WHERE published_at IS NULL;
CREATE INDEX outbox_gc ON outbox(published_at) WHERE published_at IS NOT NULL;
```

Create a missing head at version zero. In the same transaction run `UPDATE stream_head SET version=version+1 WHERE kind=? AND aggregate_id=? AND tenant_id=? AND version=? RETURNING version`. Zero rows means reload and decide again. Append exactly that sequence through one append routine. A failed insert rolls back the head. Deny runtime UPDATE, DELETE and TRUNCATE on domain_event, and restrict head changes to the routine. Store command IDs and complete command bodies inside the causing Order event so outbox cleanup cannot erase history. No snapshots needed for short sagas. For long streams use disposable snapshots at verified sequence boundaries.

### Order database

```sql
CREATE TABLE price_book (
  tenant_id uuid NOT NULL, sku text NOT NULL, currency char(3) NOT NULL,
  unit_minor bigint NOT NULL CHECK(unit_minor > 0), revision bigint NOT NULL,
  PRIMARY KEY(tenant_id,sku,currency)
);
CREATE TABLE orders (
  order_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, customer_id uuid NOT NULL,
  checkout_id uuid NOT NULL, wallet_id uuid NOT NULL, currency char(3) NOT NULL,
  total_minor bigint NOT NULL CHECK(total_minor BETWEEN 1 AND 1000000000000),
  state text NOT NULL CHECK(state IN ('RESERVING','DEBITING','ALLOCATING',
    'REVERSING','RELEASING','REVIEW','CONFIRMED','CANCELLED')),
  version bigint NOT NULL, reason text, resume_state text, pending_command uuid,
  traceparent text NOT NULL, created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL,
  UNIQUE(tenant_id,customer_id,checkout_id)
);
CREATE INDEX customer_orders ON orders(tenant_id,customer_id,created_at DESC,order_id);
CREATE INDEX order_watch ON orders(state,updated_at) WHERE state NOT IN ('CONFIRMED','CANCELLED');
CREATE TABLE order_line (
  order_id uuid REFERENCES orders, sku text, qty int NOT NULL CHECK(qty BETWEEN 1 AND 100),
  unit_minor bigint NOT NULL CHECK(unit_minor > 0), price_revision bigint NOT NULL,
  PRIMARY KEY(order_id,sku)
);
CREATE TABLE saga_timer (
  order_id uuid PRIMARY KEY REFERENCES orders, expected_version bigint NOT NULL,
  command_id uuid NOT NULL, due_at timestamptz NOT NULL, attempt int NOT NULL CHECK(attempt >= 0)
);
CREATE INDEX timer_due ON saga_timer(due_at,order_id);
```

One timer per order because the protocol has one outstanding decision at a time. For a late observation that advances version without changing the pending step, refresh expected_version while preserving due_at. The original checkout ID survives a lost HTTP response even if the client mistakenly changes its key.

### Inventory database

```sql
CREATE TABLE stock (
  tenant_id uuid, sku text, supplied bigint NOT NULL CHECK(supplied >= 0),
  held bigint NOT NULL DEFAULT 0 CHECK(held >= 0),
  allocated bigint NOT NULL DEFAULT 0 CHECK(allocated >= 0),
  version bigint NOT NULL DEFAULT 0, PRIMARY KEY(tenant_id,sku),
  CHECK(held + allocated <= supplied)
);
CREATE TABLE reservation (
  order_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, request_hash bytea,
  state text NOT NULL CHECK(state IN ('HELD','REJECTED','ALLOCATED','RELEASED')),
  version bigint NOT NULL, updated_at timestamptz NOT NULL, UNIQUE(tenant_id,order_id)
);
CREATE INDEX stale_hold ON reservation(updated_at) WHERE state='HELD';
CREATE TABLE reservation_line (
  tenant_id uuid NOT NULL, order_id uuid, sku text, qty int NOT NULL CHECK(qty BETWEEN 1 AND 100),
  PRIMARY KEY(order_id,sku), FOREIGN KEY(tenant_id,order_id) REFERENCES reservation(tenant_id,order_id),
  FOREIGN KEY(tenant_id,sku) REFERENCES stock
);
CREATE INDEX holds_by_sku ON reservation_line(tenant_id,sku,order_id);
```

A RELEASED row can exist before any reserve. This permanent fence rejects a late reserve. A stale hold triggers an alert and saga lookup. Expiry of a Redis key never frees durable stock.

### Payment database

```sql
CREATE TABLE account (
  account_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, owner_id uuid NOT NULL,
  kind text NOT NULL CHECK(kind IN ('WALLET','ESCROW','FUNDING')),
  currency char(3) NOT NULL, balance_minor bigint NOT NULL DEFAULT 0,
  version bigint NOT NULL DEFAULT 0, CHECK(kind='FUNDING' OR balance_minor >= 0),
  UNIQUE(tenant_id,owner_id,kind,currency), UNIQUE(tenant_id,account_id,currency)
);
CREATE TABLE ledger_tx (
  tx_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, order_id uuid,
  kind text NOT NULL CHECK(kind IN ('FUND','DEBIT','REFUND')),
  operation_id uuid NOT NULL UNIQUE, currency char(3) NOT NULL,
  amount_minor bigint NOT NULL CHECK(amount_minor BETWEEN 1 AND 1000000000000),
  reverses uuid UNIQUE REFERENCES ledger_tx, created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE(tenant_id,order_id,kind), UNIQUE(tenant_id,tx_id,currency),
  CHECK((kind='FUND')=(order_id IS NULL)), CHECK((kind='REFUND')=(reverses IS NOT NULL))
);
CREATE INDEX journal_time ON ledger_tx(tenant_id,created_at,tx_id);
CREATE TABLE ledger_entry (
  tx_id uuid, line smallint CHECK(line IN (1,2)), tenant_id uuid NOT NULL,
  account_id uuid NOT NULL, currency char(3) NOT NULL, delta_minor bigint NOT NULL,
  PRIMARY KEY(tx_id,line), CHECK(delta_minor <> 0),
  FOREIGN KEY(tenant_id,tx_id,currency) REFERENCES ledger_tx(tenant_id,tx_id,currency),
  FOREIGN KEY(tenant_id,account_id,currency) REFERENCES account(tenant_id,account_id,currency)
);
CREATE INDEX account_history ON ledger_entry(account_id,tx_id);
CREATE TABLE payment (
  order_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, wallet_id uuid NOT NULL,
  currency char(3) NOT NULL, amount_minor bigint NOT NULL CHECK(amount_minor > 0),
  state text NOT NULL CHECK(state IN ('DEBITED','DECLINED','VOIDED','REFUNDED')),
  debit_tx uuid UNIQUE REFERENCES ledger_tx, refund_tx uuid UNIQUE REFERENCES ledger_tx,
  version bigint NOT NULL, updated_at timestamptz NOT NULL,
  CHECK((state IN ('DEBITED','REFUNDED'))=(debit_tx IS NOT NULL)),
  CHECK((state='REFUNDED')=(refund_tx IS NOT NULL))
);
CREATE INDEX payment_watch ON payment(state,updated_at);

CREATE FUNCTION assert_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM ledger_entry WHERE tx_id=NEW.tx_id
    HAVING count(*)=2 AND count(DISTINCT account_id)=2
      AND sum(delta_minor)=0 AND max(delta_minor)=NEW.amount_minor
  ) THEN RAISE EXCEPTION 'invalid transfer %', NEW.tx_id;
  END IF;
  RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER balanced_transfer AFTER INSERT ON ledger_tx
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION assert_balanced();
```

This deliberately supports two-leg transfers only. A committed transaction has both possible line numbers occupied. Prohibit edits, deletes, truncation and direct application inserts to the journal. Permit only a controlled posting routine with fixed search path and restricted execute privileges. It checks matching tenant, currency, owner, amount and exact inverse legs for a refund. Account balances start at zero. FUND posts from a signed funding contra-account. DEBIT moves wallet funds to an escrow account owned by the order ID. REFUND moves them back. Per-order escrow prevents contention on one merchant balance and protects refunds. Confirmed funds remain in escrow pending a future settlement workflow. A missing wallet may still be referenced in a void fence, hence no wallet FK on payment.

### Notification and Replay databases respectively

```sql
CREATE TABLE receipt (
  receipt_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, customer_id uuid NOT NULL,
  order_id uuid NOT NULL UNIQUE, outcome text NOT NULL CHECK(outcome IN ('CONFIRMED','CANCELLED')),
  template_version int NOT NULL, body jsonb NOT NULL, created_at timestamptz NOT NULL
);
CREATE INDEX receipt_feed ON receipt(tenant_id,customer_id,created_at DESC);
```

```sql
CREATE TABLE timeline (
  message_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, order_id uuid NOT NULL,
  source text NOT NULL, aggregate_id uuid NOT NULL, seq bigint NOT NULL,
  cause_id uuid NOT NULL, envelope jsonb NOT NULL, indexed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX timeline_lookup ON timeline(tenant_id,order_id,source,seq);
CREATE INDEX timeline_cause ON timeline(cause_id);
CREATE TABLE simulation (
  run_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, actor uuid NOT NULL, order_id uuid NOT NULL,
  fork_seq bigint NOT NULL, head_seq bigint NOT NULL, policy_version text NOT NULL,
  seed bigint NOT NULL, injections jsonb NOT NULL, result jsonb NOT NULL, created_at timestamptz NOT NULL
);
CREATE INDEX simulation_history ON simulation(tenant_id,order_id,created_at DESC);
CREATE TABLE chaos_action (
  action_id uuid PRIMARY KEY, tenant_id uuid NOT NULL, actor uuid NOT NULL,
  target text NOT NULL, specification jsonb NOT NULL, requested_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL, status text NOT NULL, result jsonb
);
CREATE INDEX chaos_pending ON chaos_action(expires_at) WHERE status='PENDING';
```

Replay uses its quarantine table directly for index errors and rebuilds from source. It has no business outbox. A pending chaos action is its own durable work item. Retain order and financial facts, logical fences and operation identities for the supported lifetime of an order. Archive cold history with indexed retrieval, tested restoration and tenant access controls. Purge published outbox rows after 24 h, inbox after 45 days only with enduring domain guards, simulations after 7 days. Keep write-key mappings for the lifetime of the resource, including tombstones for deleted simulations. Never evict unprocessed messages.

## 3. Event and command contracts

### Transport

All six business topics use the UTF-8 key `tenantId/orderId`, 48 partitions each in the capacity model, delete retention, replication factor 3, minimum two in-sync replicas, producer idempotence and acknowledgements from all in-sync replicas. Local Compose uses six partitions and one replica. A topic abbreviation below expands to `nexus.<name>.v1`.

| ID | Name | Producer | Consumer groups besides replay-index | Retention |
|---|---|---|---|---|
| IC | inventory.commands | Order | inventory-worker | 7 d |
| IE | inventory.events | Inventory | order-stock | 14 d |
| PC | payment.commands | Order | payment-worker | 7 d |
| PE | payment.events | Payment | order-money | 14 d |
| OE | order.events | Order | notification-worker, filtering terminal events | 30 d |
| NE | notification.events | Notification | none | 14 d |
| DLT | full source topic suffixed with .dlt.<group> | failing handler's quarantine relay | restricted operations reader | 30 d |

DLTs preserve original partition and key where valid, otherwise key by source coordinates. Replay-index consumes every business topic independently. It uses local quarantine without a further DLT. Kafka orders records inside a partition only. There is no clock-based order across topics. The publisher sends increasing stream sequence and ordinal per topic/key, yet delayed duplicates are possible. Carry cause IDs and enforce domain fences even when normal transport is ordered. Migrate to a new topic with a coordinated drain for partition count changes.

### Envelope and catalog

```json
{
  "messageId":"00000000-0000-4000-8000-000000000003",
  "type":"StockReserved","schemaVersion":1,
  "tenantId":"10000000-0000-4000-8000-000000000001",
  "orderId":"20000000-0000-4000-8000-000000000001",
  "source":"inventory","aggregateType":"Reservation",
  "aggregateId":"20000000-0000-4000-8000-000000000001","seq":1,
  "causeId":"00000000-0000-4000-8000-000000000002",
  "traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "occurredAt":"2026-12-19T12:00:00.083Z","policyVersion":"checkout-1",
  "payload":{"lines":[{"sku":"BLUE","qty":2}],"stockAfter":[{"sku":"BLUE","free":1}]}
}
```

Events use event_id as messageId. Commands have distinct message IDs, the causing Order event's sequence and its ID as causeId. Results reference the triggering command. Root causes use the ingress request UUID. orderId is the saga correlation ID and the reservation/payment identity. Retry the same logical operation with the same semantic arguments. A deliberate new attempt has a new command ID. The business key remains orderId plus operation.

All rows below are **schema version 1**. The topic table defines the producer and consumers for every row. Fields are required unless marked ?. IDs are UUIDs, timestamps UTC RFC 3339, qty and attempt integers, amounts decimal strings, codes uppercase enums. **L** means lines[{sku,qty}], **M** means {customerId,walletId,currency,amountMinor}. **D** is included in every OE payload and contains {from?,to,inputId,inputType,inputPayload,decidedAt,deadline?,attempt,reason?,commands[]}. Each command descriptor has {messageId,type,schemaVersion,payload}. Input payload is a normalized copy of the triggering fact, without nested history. The root event records catalog values. Use the same D for no-op observations.

| Topic | Message | Additional payload or full participant payload |
|---|---|---|
| OE | OrderAccepted | checkoutId, M, pricedLines[{sku,qty,unitMinor,priceRevision}], deadlinesMs by step |
| OE | ReservationAccepted | L, stockAfter[{sku,free}] |
| OE | DebitAccepted | txId, balanceAfterMinor |
| OE | CancellationStarted | reason, failedStep, evidenceId? |
| OE | ReversalAccepted | outcome, refundTxId? |
| OE | StepRetried | step, previousCommandId, attempt |
| OE | ReviewRequired | step, code, resumeState |
| OE | ReviewResumed | step, operatorId, ticket |
| OE | LateResultObserved | originalCommandId, disposition |
| OE | OrderConfirmed | M, txId, allocationId |
| OE | OrderCancelled | M, reason, refundTxId? |
| IC | ReserveStock | L |
| IC | AllocateStock | reservationId equal to orderId |
| IC | ReleaseStock | reason |
| IE | StockReserved | L, stockAfter[{sku,free}] |
| IE | StockRejected | code OUT_OF_STOCK, UNKNOWN_SKU or FENCED, sku? |
| IE | StockAllocated | allocationId equal to orderId, L |
| IE | AllocationRejected | code SEALED_UNALLOCATED, evidenceId |
| IE | StockReleased | previousState, L, possibly empty |
| IE | InventoryConflict | operation, actualState, code |
| PC | DebitWallet | M |
| PC | ReverseDebit | M, reason |
| PE | WalletDebited | M, txId, balanceAfterMinor |
| PE | DebitDeclined | code INSUFFICIENT_FUNDS, INVALID_WALLET or FENCED |
| PE | DebitReversed | outcome VOIDED or REFUNDED, debitTxId?, refundTxId? |
| PE | PaymentConflict | operation, actualState, code |
| NE | ReceiptCreated | receiptId, customerId, outcome, templateVersion |
| DLT | DeliveryFailed | sourceTopic, partition, offset, handler, originalId?, code, attempts, quarantineRef |

Local-only facts, also v1, are Inventory StockSupplied{sku,quantity,adjustmentId} on a stock stream and Payment WalletFunded{walletId,currency,amountMinor,txId} on a wallet stream. The owning service consumes them for local reconstruction. Neither has an orderId or Kafka publication. Seed through these same operations. Price book rows are reference data. The price used is embedded in OrderAccepted.

Commit JSON Schema files, valid/invalid fixtures and generated Java records per type. CI checks backward and forward compatibility against all retained versions. Add optional fields with deterministic defaults, tolerate unknown fields, explicitly map unknown enum values to quarantine for decisions. Never reinterpret an existing field. Breaking changes use a new major topic, dual readers and a cutover watermark with shared logical IDs to deduplicate. Upcast old facts in memory, retain original bytes or JSON and keep historical decision policies executable. Distinguish schema version, aggregate sequence and policy version.

## 4. Saga protocol

```mermaid
stateDiagram-v2
  [*] --> RESERVING: OrderAccepted
  RESERVING --> DEBITING: StockReserved
  RESERVING --> RELEASING: reject / cancel / timeout
  DEBITING --> ALLOCATING: WalletDebited
  DEBITING --> REVERSING: decline / cancel / timeout
  ALLOCATING --> CONFIRMED: StockAllocated
  ALLOCATING --> REVERSING: sealed rejection
  REVERSING --> RELEASING: DebitReversed
  RELEASING --> CANCELLED: StockReleased
  ALLOCATING --> REVIEW: unresolved
  REVERSING --> REVIEW: unresolved
  RELEASING --> REVIEW: unresolved
  RESERVING --> REVIEW: conflict
  DEBITING --> REVIEW: conflict
  REVIEW --> ALLOCATING: retry allocation
  REVIEW --> REVERSING: retry reversal
  REVIEW --> RELEASING: retry release
  REVIEW --> RESERVING: resume reserve
  REVIEW --> DEBITING: resume debit
  CONFIRMED --> [*]
  CANCELLED --> [*]
```

**Point of commitment.** Once AllocateStock is durably requested, a customer cancellation returns 409. A missing allocation reply could mean goods have been allocated. Only a permanent Inventory fence proving allocation did not and cannot happen permits reversal at this point. No timeout can supply that proof.

| Current state and deadline on entry | Input | Atomic decision and outgoing action |
|---|---|---|
| Absent | valid checkout | OrderAccepted → RESERVING, ReserveStock |
| RESERVING, 3 s | StockReserved | ReservationAccepted → DEBITING, DebitWallet |
| RESERVING | StockRejected, cancellation or timer | CancellationStarted → RELEASING, ReleaseStock even if no hold is visible |
| DEBITING, 5 s | WalletDebited | DebitAccepted → ALLOCATING, AllocateStock |
| DEBITING | DebitDeclined, cancellation or timer | CancellationStarted → REVERSING, ReverseDebit even after a decline |
| ALLOCATING, 3 s | StockAllocated | OrderConfirmed → CONFIRMED, remove timer |
| ALLOCATING | AllocationRejected with sealed evidence | CancellationStarted → REVERSING, ReverseDebit |
| REVERSING, 5 s | DebitReversed | ReversalAccepted → RELEASING, ReleaseStock |
| RELEASING, 3 s | StockReleased | OrderCancelled → CANCELLED, remove timer |
| ALLOCATING, REVERSING, RELEASING | deadline without result | StepRetried, reissue same operation with a fresh command ID. After five retries enter REVIEW |
| Any active state | conflicting identity, impossible outcome, participant conflict, irrecoverable input | ReviewRequired → REVIEW, preserve pending step and evidence, alert |
| REVIEW, no automatic timeout | authorized resume with ticket and expected version after diagnosis | ReviewResumed, restore saved step, reissue only that step and reset retry budget |
| Terminal | duplicate, late or conflicting result | No new business command. Record novel late evidence, page on contradiction, open incident without rewriting outcome |

Timers use database time. Workers claim due rows with SKIP LOCKED in short transactions, verify current version and command, and serialize with the same order lock as API and result handlers. Use one lock order throughout, order first then timer, by selecting due candidate IDs before locking orders. First committed decision wins. An overdue timer that loses the race is stale. Use step deadline × 2^attempt capped at 60 s plus recorded jitter of 0–250 ms for recovery retries. Repeated cancellation during compensation returns current status. REVIEW rejects customer changes. Receipt creation is outside saga finality.

**Result rules.** Match tenant, order, originating command, operation, amount where present and step lineage. Accept an earlier attempt's success for the same still-pending operation. Identical message IDs are inbox duplicates. New stale successes after cancellation never move the saga forward. LateResultObserved records them while the existing compensating command remains outstanding. In REVIEW retain observations for inspection and require explicit resume. Unexpected IDs go to quarantine. A contradictory allocation and release is an incident, never an invitation to guess.

**Participant transitions.** Serialize on a durable order identity, including when absent, using a transaction-scoped advisory lock before lookup or insert. A repeat command with a new ID returns a fresh fact for the existing outcome without applying it twice. Preserve original receipt values for repeated results. Reject mismatched arguments.

| Owner | Allowed transitions and compensation |
|---|---|
| Inventory | Reserve creates HELD or REJECTED. Allocate changes HELD to ALLOCATED with held reduced and allocated increased. A permanent business refusal while HELD must atomically free the hold and seal RELEASED before AllocationRejected. REJECTED and RELEASED are also sealed. Missing or inconsistent history on allocation means conflict. Release maps absent, HELD or REJECTED to RELEASED and is repeatable. ALLOCATED cannot release. |
| Payment | Debit creates DEBITED or DECLINED. Reverse maps absent or DECLINED to VOIDED and DEBITED to REFUNDED. A reverse received first blocks future debits. Repeated reverse returns the stored result. A debit after VOIDED or REFUNDED returns FENCED. |
| Notification | Insert one receipt for confirmed or cancelled. Duplicate terminal facts return the existing receipt. Contradictory facts alert and quarantine. |

### Normal exchange and ambiguous debit

```mermaid
sequenceDiagram
  participant C as Client
  participant O as Order
  participant I as Inventory
  participant P as Payment
  participant N as Notification
  C->>O: POST order with key
  O-->>C: 202 and status URL
  O->>I: ReserveStock via Kafka
  I-->>O: StockReserved
  O->>P: DebitWallet
  alt Debit observed normally
    P-->>O: WalletDebited
    O->>I: AllocateStock
    I-->>O: StockAllocated
    O->>N: OrderConfirmed
  else Deadline wins after debit commit
    O->>P: ReverseDebit
    P-->>O: WalletDebited arrives late, observed only
    P-->>O: DebitReversed with refund transaction
    O->>I: ReleaseStock
    I-->>O: StockReleased
    O->>N: OrderCancelled
  end
```

## 5. Consistency and correctness

### Three boundaries where duplication occurs

1. **HTTP.** Require Idempotency-Key for every mutating endpoint, including controls, resume and internal operations. Authenticate first. Scope by tenant, principal, method plus concrete path and key. Hash the validated canonical body, path arguments and If-Match. Acquire a transaction advisory lock on this scope, reread api_key_result, return the stored status, body and stable headers on match, or 409 KEY_REUSED on mismatch. Commit a new result and domain change together. Store successful and definitive business outcomes. Roll back infrastructure failures. A replay precedes fresh version checks. Never cache access tokens or per-attempt trace headers. A different key with the same checkout ID compares original intent and returns the existing resource or 409.
2. **PostgreSQL → Kafka.** Persist facts, projection, deadline and publication rows in one commit. A relay selects the earliest unpublished row per topic/key by event sequence and ordinal, using an anti-join for earlier unpublished rows and FOR UPDATE SKIP LOCKED on candidates. Hold row locks through a bounded batched broker acknowledgement using a dedicated pool. Mark only acknowledged rows. Back off failed rows without skipping a predecessor. A crash after acknowledgement republishes the same ID. Monitor lock time and oldest row. A CDC relay is an alternative if polling becomes expensive.
3. **Kafka → PostgreSQL.** Disable auto-commit. Insert inbox row with ON CONFLICT DO NOTHING RETURNING, check identity on coordinate conflicts, apply the guarded operation, append facts and outgoing messages, commit, then acknowledge the contiguous offset. Rollback includes inbox. After a rebalance, redelivery hits the same guard. Retain business uniqueness after inbox expiry. Exactly-once effects apply to local committed operations. Kafka alone cannot atomically commit an unrelated SQL transaction. See [Kafka delivery semantics](https://kafka.apache.org/41/design/design/).

### Inventory concurrency

Acquire short Redis leases in sorted SKU order using SET NX PX 1500 with a random reservation token per owner. Release by atomic compare-and-delete. On contention retry twice with 5–20 ms jitter, then use SQL directly under a bounded pool. Redis expiry, failover and duplicate owners cannot grant a sale. Read all versions and update in sorted order inside one transaction.

```sql
UPDATE stock SET held=held+:qty, version=version+1
 WHERE tenant_id=:tenant AND sku=:sku AND version=:read_version
   AND supplied-held-allocated >= :qty
 RETURNING version;
```

Zero rows means roll back all lines to a savepoint and reread. Distinguish genuine shortage from a version collision. Retry transient collisions three times then use sorted row locks and recheck. Record a rejection only after a consistent check. Allocation and release condition on reservation state and stock counts in the same commit. Concurrent requests cannot consume the same final unit. No remote operation runs between individual stock updates.

### Payment concurrency and audit

Lock the payment identity, validate wallet ownership against authenticated customer and tenant, lock both accounts in account_id order using SELECT FOR UPDATE, and condition the wallet decrement on sufficient balance. Under READ COMMITTED the competing writer must observe the updated row. Insert one header, the signed pair, payment result, projection changes, event and outbox in one transaction. A failed decrement yields DECLINED without a journal entry. An ambiguous commit is resolved by operation ID. Unique reversal and order constraints make replay safe. See [PostgreSQL row locks](https://www.postgresql.org/docs/current/explicit-locking.html).

For a 2,500-cent purchase the wallet entry is −2,500 and escrow is +2,500. A refund creates a second transaction with inverse entries referencing the first. Never edit posted history. A deferred trigger prevents an unbalanced transaction even if the application forgets an entry.

Run these independent checks on a consistent repeatable-read snapshot. Incremental checks every minute inspect new transactions and changed accounts with overlap and deduplication. A nightly full scan catches missed rows. A global zero by itself can hide two offsetting errors.

```sql
SELECT t.tx_id FROM ledger_tx t LEFT JOIN ledger_entry e USING(tx_id)
GROUP BY t.tx_id,t.amount_minor
HAVING count(e.line)<>2 OR count(DISTINCT e.account_id)<>2
    OR sum(e.delta_minor)<>0 OR max(e.delta_minor)<>t.amount_minor;

SELECT tenant_id,currency,sum(delta_minor) FROM ledger_entry
GROUP BY tenant_id,currency HAVING sum(delta_minor)<>0;

SELECT a.account_id FROM account a LEFT JOIN ledger_entry e USING(account_id)
GROUP BY a.account_id,a.balance_minor
HAVING a.balance_minor<>coalesce(sum(e.delta_minor),0);
```

Also validate inverse legs, owner and currency, exactly one net debit per confirmed order and zero net charge per cancelled order through versioned service reports. Exclude pending sagas from terminal comparisons. Recheck discrepancies against primaries. Freeze affected posting scope and page immediately on confirmed imbalance. Correct through reviewed compensating entries or a projection rebuild. A watchdog compares active holds and escrow to Order status and flags missing or stalled counterparts.

## 6. Time Travel Debugger

### Truth, indexing and replay

Order's contiguous stream answers “what did the orchestrator know at step k?” Participant streams answer “what committed elsewhere?” Kafka transport metadata answers “when did this consumer see it?” Keep these separate. A missing notification or a delayed result must never change historical order state.

```mermaid
flowchart LR
  H["Order history through N"] --> V["Verify continuity and upcast"]
  V --> F["Fold historical events through k"]
  F --> A["Actual state at k"]
  F --> B["Branch with virtual clock"]
  B --> D["Same pure decision policy"]
  D --> X["In-memory Inventory and Payment"]
  X --> B
  D --> Y["Diff effects and invariants"]
  K["Kafka and source histories"] --> C["Causal graph"]
  C --> A
```

1. Read a fixed Order head N from the owner. Page events through N, checking tenant, unique IDs, contiguous sequences 1…N and supported versions. On a gap, refetch from the primary or archive. Return an explicit incomplete range if still missing. Never silently skip facts.
2. Fold `evolve(state,event)` from empty through selected sequence k. This function never emits commands, reads a clock or contacts a service. Display the before/after diff and saved command descriptors. At N compare against the projection at the same version. A discrepancy raises a diagnostic, never a live repair.
3. Join service histories on causeId → messageId and local stream sequence. Add command nodes from saved descriptors. Deduplicate Kafka copies by ID. Use a topological sort with deterministic tie breaking by source and sequence, then ID. Mark concurrent events as concurrent. Show observed timestamps and possible clock skew. An event committed before a crash can appear in source history before it appears in Kafka. Missing sources get a visible incomplete badge.
4. Replay-index is a disposable search cache. On a miss, fetch service-owned histories concurrently using read-only credentials. After retention expiry rebuild from the same APIs, including receipt facts. Store each fact and its inbox record together. A full rebuild uses a fresh index and handler generation, backfills to fixed heads, merges buffered live data by ID and then switches readers.

### What-if execution

Fork at the **end of an Order decision**, with its outgoing commands pending. Reconstruct known local effects from the prefix and recorded result payloads. Never assume unseen remote effects were absent. For ambiguous or unavailable balances require explicit starting assumptions or return 422 MISSING_BASELINE. For the demo, specify wallet balance before debit as 5,000 and free units after the hold as one. Show those assumptions in the comparison. Later actual history is the comparison target only.

Use the pinned Java decision library `decide(state,input,virtualTime,policy)` plus in-memory participant models. Schedule by (virtual time, stable priority, insertion index), derive IDs from run seed and step number, and record tie choices. Apply faults to the nth matching operation. Supported faults are REJECT, DELAY, DROP_BEFORE_COMMIT, COMMIT_DROP_REPLY, DUPLICATE and CRASH_AFTER_COMMIT. Models implement the same fences and journal checks. Stop at a terminal state, REVIEW, 500 inputs or 10 virtual minutes and label truncation. Save inputs, policy, seed and output. A repeated run with identical inputs must have an identical normalized output.

Run the simulator with no Kafka producer, production repository, HTTP client or business credentials. Replay supplies immutable inputs and alone persists results. Enforce dependencies with ArchUnit. This is a counterfactual under stated assumptions. Live concurrent demand cannot be reconstructed from one order.

### Live delivery and screens

Use fetch-based SSE with Authorization and Last-Event-ID headers. The order stream uses numeric Order sequence as its cursor. Subscribe to local wakeups before reading the durable backlog, drain through the head, then query missing sequences on wakeup or every 2 s. All replicas can read durable history even when Kafka consumer groups split ownership. Deduplicate by order and sequence. A participant-index update sends an unnumbered invalidate signal with a source watermark. Fetch the current graph on reconnect and periodically for missed invalidations. Use heartbeats every 15 s, disable proxy buffering, bound each client queue at 256 messages and disconnect slow clients for catch-up. Close at token expiry and reconnect with refreshed credentials. No token in the URL.

```text
id: 2
event: decision
data: {"seq":2,"type":"ReservationAccepted","from":"RESERVING","to":"DEBITING","pending":"DebitWallet"}

event: source-updated
data: {"source":"payment","through":1}

```

| React route | Interaction | API data |
|---|---|---|
| /checkout | Product quantity, wallet, stable checkout ID, submit and cancel | price book, wallet, POST order and status |
| /orders | Filter owned orders by state, age and ID | cursor-paged orders |
| /debug/:id | Swimlanes per service, pending deadline, trace link, actual vs observed time, event JSON | timeline, SSE and order history |
| /debug/:id/at/:seq | Scrub, step, inspect stock and debit evidence, see unknown values explicitly | state at sequence, ledger by order |
| /debug/:id/compare | Choose fault, seed and assumed balances, compare resulting commands, money and stock | simulation create and get |
| /ops | Review queue, retry ticket, quarantine count, audit status, demo-only action log | review, audit and chaos APIs |

### Real chaos controls

Compose demo profile only, isolated synthetic tenant, one target replica and a separate DEMO_ADMIN permission. Allowlist order, inventory, payment and notification. The target exposes a private authenticated test hook, absent from production builds. A durable Replay action is dispatched with actionId as the key. The target stores the accepted instruction in its common api_key_result body and a one-shot consumption marker under a separate internal operation key. Validate target, expiry and optional order filter. Delay only the selected handler before its transaction, at most 10 s. For a kill, consume the marker durably before exiting the JVM. For AFTER_DEBIT_COMMIT, include the marker in the debit transaction and gate the demo outbox relay until exit, then halt before consumer acknowledgement. Restart clears the in-memory gate. A missed exit is reported as unverified until a changed instance boot ID is observed. Never repeatedly kill on redelivery.

Require explicit UI confirmation, a 30 s expiry, one active action at a time, target boot ID, audit record and cooldown. Display actual health independently. No shell strings, Docker socket, arbitrary URLs or production control routes. Replay itself is excluded because it owns recovery evidence. Test gateway and Replay outages externally.

## 7. HTTP contracts

OpenAPI conventions below use base /v1, JSON, bearer authentication and UUID path parameters except SKU. All write requests require Idempotency-Key (8–128 printable ASCII characters). If-Match carries the quoted numeric order version for cancellation and resume. Responses include X-Request-Id and trace correlation. Return ETag on order reads, Location on accepted creation. Pagination uses an opaque tenant-bound cursor with a stable ID tie breaker and limit 1–100. List responses use {items,nextCursor}. Time values are UTC. Unknown fields are rejected on writes.

| Owner | Method and path | Request → success | Access |
|---|---|---|---|
| Gateway | GET /session | → 200 {subject,tenantId,roles,expiresAt} | authenticated |
| Order | GET /products?currency=USD | → 200 list of {sku,unitMinor,currency,revision} | CUSTOMER |
| Order | POST /orders | checkout below → 202 OrderStatus | CUSTOMER |
| Order | GET /orders?state=&cursor= | → 200 OrderStatus list | CUSTOMER own, SUPPORT tenant |
| Order | GET /orders/{id} | → 200 OrderStatus plus pricedLines, reason?, pendingStep?, dueAt? | owner or SUPPORT |
| Order | POST /orders/{id}/cancel | {reason} → 202 OrderStatus | owner |
| Order | POST /orders/{id}/resume | {ticket} → 202 OrderStatus | OPERATOR |
| Inventory | GET /stock/{sku} | → 200 {sku,free,asOf,version} | CUSTOMER or SUPPORT |
| Inventory | GET /reservations/{id} | order ID → 200 {orderId,state,lines,version} | SUPPORT |
| Payment | GET /wallets/{id} | → 200 {walletId,currency,balanceMinor,version} | owner |
| Payment | GET /ledger/orders/{id} | → 200 {transactions:[{txId,kind,currency,entries:[{accountId,deltaMinor}]}]} | AUDITOR |
| Payment | GET /audit | → 200 {asOf,imbalances,balanceMismatches,lastFullScan} | AUDITOR |
| Notification | GET /receipts?cursor= | → 200 receipt list with orderId, outcome, body, createdAt | owner |
| Replay | GET /orders/{id}/timeline?afterSeq=0&limit=50 | → 200 {headSeq,decisions,nodes,edges,missingSources,nextCursor} | DEBUGGER |
| Replay | GET /orders/{id}/state?seq=2 | → 200 {seq,state,pending,effects,unknowns} | DEBUGGER |
| Replay | GET /orders/{id}/stream | → 200 text/event-stream | DEBUGGER |
| Replay | POST /orders/{id}/simulations | fork below → 201 {runId,actual,simulated,diff,assumptions} | DEBUGGER |
| Replay | GET /simulations/{runId} | → 200 stored comparison | DEBUGGER creator |
| Replay | POST /chaos | {target,mode,hook,delayMs?,orderId?,bootId,ttlSeconds} → 202 {actionId,status} | DEMO_ADMIN |
| Replay | GET /chaos?cursor= | → 200 action list including observed restart | DEMO_ADMIN |
| Each business owner | GET /internal/history/orders/{id}?after=&through=&limit= | → 200 {head,events,nextCursor} including command descriptors | Replay service identity |
| Demo targets | POST /internal/faults | action specification plus actionId → 202 {actionId,bootId} | Replay demo identity |
| All services | GET /actuator/health/readiness, /actuator/health/liveness, /actuator/prometheus | → health JSON or metrics text | private monitoring network |

Internal and actuator paths are outside /v1 and never routed publicly. OPERATOR also has tenant status access. Debugger views redact wallet IDs, amounts and ledger details unless additionally authorized. The demo identity combines roles on synthetic data. Stock supplies and wallet funding use an idempotent fixture runner with stable adjustment and operation IDs, never public endpoints.

### Checkout example

```http
POST /v1/orders HTTP/1.1
Authorization: Bearer <access-token>
Idempotency-Key: checkout-blue-0042
Content-Type: application/json

{"checkoutId":"30000000-0000-4000-8000-000000000001","walletId":"40000000-0000-4000-8000-000000000001","currency":"USD","lines":[{"sku":"BLUE","qty":2}]}
```

```http
HTTP/1.1 202 Accepted
Location: /v1/orders/20000000-0000-4000-8000-000000000001
ETag: "1"
Content-Type: application/json

{"orderId":"20000000-0000-4000-8000-000000000001","state":"RESERVING","version":1,"currency":"USD","totalMinor":"2500","createdAt":"2026-12-19T12:00:00Z"}
```

### Simulation example

POST /v1/orders/20000000-0000-4000-8000-000000000001/simulations with key branch-blue-0042.

```json
{
  "forkSeq":2,"headSeq":4,"seed":42,
  "assumptions":{"walletBeforeMinor":"5000","freeAfterHold":{"BLUE":1}},
  "injections":[{"operation":"DebitWallet","occurrence":1,"fault":"COMMIT_DROP_REPLY"}]
}
```

```json
{
  "runId":"50000000-0000-4000-8000-000000000001",
  "actual":{"state":"CONFIRMED","walletMinor":"2500","free":{"BLUE":1}},
  "simulated":{"state":"CANCELLED","walletMinor":"5000","free":{"BLUE":3}},
  "diff":{"newCommands":["ReverseDebit","ReleaseStock"],"netChargeMinor":"0"},
  "assumptions":{"walletBeforeMinor":"5000","freeAfterHold":{"BLUE":1}}
}
```

### Security and errors

Use OIDC authorization code with PKCE for React, short-lived access tokens held in memory and a local issuer for Compose. Validate issuer, audience, explicit allowed signing algorithms, signature, expiry and not-before at Gateway and each resource service. Cache issuer keys, refresh on rotation and reject unknown keys if refresh fails. Ignore inbound identity headers, derive tenant and customer from verified claims, enforce ownership in SQL and return 404 for inaccessible objects. Use TLS, internal workload identities, Kafka least-privilege ACLs, restricted CORS and separate audit permissions. Follow [JWT best practices](https://www.rfc-editor.org/rfc/rfc8725.html).

Gateway Redis token buckets per tenant and subject allow 10 checkout writes/s burst 20, 60 reads/s burst 100, 5 simulations/min and 2 chaos actions/min. Limit SSE to 3 per subject and enforce a tenant ceiling. Configure the benchmark tenant above 1,000 orders/s. On rate-limit Redis failure use conservative local buckets for normal requests and fail closed for privileged writes. Reject excess with 429 and Retry-After.

Map domain exceptions centrally via Spring RestControllerAdvice and a matching reactive Gateway error handler. Use application/problem+json. Return 400 malformed, 401 invalid token, 403 missing role, 404 missing resource, 409 business/key conflict, 412 stale version, 422 invalid input, 428 missing precondition, 429 throttled, 503 unavailable and 504 uncertain gateway timeout. A decline after acceptance appears on the order resource. Never expose SQL, stack traces or raw JWTs.

```json
{"type":"urn:nexus:problem:key-reused","title":"Idempotency key reused","status":409,"code":"KEY_REUSED","detail":"The key belongs to a different checkout request.","instance":"/v1/orders","requestId":"req-42","retryable":false}
```

After a timeout or uncertain 5xx, retry the identical request with the original key. Poll the Location when known. Never generate a second checkout identity to resolve uncertainty.

## 8. Resilience and failure analysis

Starting limits per instance, subject to load tests. Use Resilience4j semaphore bulkheads, no unbounded queues and end-to-end deadlines. Default breaker per remote dependency opens at 50% failures or 60% slow calls over 50 calls, minimum 20, 10 s open, 5 half-open probes. Slow means over 80% of that call's timeout. Count network errors and 5xx, exclude business refusals. Retries below are additional attempts with full jitter inside the budget.

| Boundary | Timeout | Retry | Bulkhead and breaker behavior |
|---|---|---|---|
| Gateway → Order write | 40 ms connect, 300 ms total | 0 | 128, default breaker, 503/504 with same-key guidance |
| Gateway → service GET | 250 ms per try, 550 ms overall | 1 after up to 25 ms for transient failure | 128 per service, default |
| Gateway → Replay simulation or chaos | 2 s simulation, 500 ms action | 0 | 8 simulations, 2 actions, separate default breakers |
| Gateway → SSE | 2 s connect, 45 s idle | browser reconnect 1–15 s jitter | 500 streams per replica, breaker on handshake only |
| Replay → history | 400 ms per page, 1 s total per source request | 1 | 16 per owner, default, show partial evidence |
| Replay → demo hook | 300 ms | 1 with same actionId within TTL | 1, stop on changed boot ID |
| Gateway → issuer JWKS | 500 ms | 1 background refresh | 2, default, use valid cached keys |
| Gateway or Inventory → Redis | 15 ms | 0 on network failure | 32, open 5 s, fallback per service |
| Handler → PostgreSQL | acquire 50 ms, lock 100 ms, statement 500 ms | up to 3 serialization/deadlock retries at 10/30/90 ms if budget permits | 24 application connections, 4 relay connections, pool and readiness gate |
| Relay → Kafka | 1 s request, 3 s delivery | client within budget, then durable 250 ms–30 s exponential jitter indefinitely | 4 batches, pause probes during broker loss |
| Kafka → handler | 2 s processing budget, 60 s max poll interval with bounded polls | transient 100/500/2,000 ms then classify | 8 workers per replica, partition pause on systemic failure |

Separate client deadlines from saga deadlines. Do not stack gateway, SDK and business retries on the same operation. Bound poll batch size to fit max poll interval or pause and heartbeat during backoff. Apply database settings appropriate for the relay's longer acknowledgement window.

**Dead letters.** For malformed bytes, unknown incompatible schema or repeatable handler defects, store original bytes, headers, coordinates, error and key in quarantine before committing the offset. A relay sends DeliveryFailed to the group DLT and marks delivery using a reserved inbox handler ID derived from coordinates. Restrict raw payload access. Alert with correlated order when known. Park dependent operations if their prerequisite cannot be established. Repair the consumer, validate against a fixture, then an audited operator CLI invokes the same handler on the stored record with its original ID, inbox checks and coordinates. Commit redriven_at with success. Do not rewind unrelated partitions. A database or broker outage pauses consumption, never dead-letters the backlog. Poisoned outgoing records block that key until repaired.

| Failure | Customer-visible effect and invariant | Recovery |
|---|---|---|
| Gateway outage or broken response | No response, commit may have succeeded | Healthy replica, reuse key, recover original ID |
| Order service or database down | No new acceptance on unavailable writer, existing participants may finish | Restart or promote safe replica, resume timers and results, first durable decision wins |
| Kafka down or insufficient replicas | Accepted orders pending, outboxes grow, timeouts can enqueue compensation | Resume ordered publishing. Shed new checkout at oldest unsent >30 s or storage >80%, reserve capacity for recovery |
| Redis down or lease expires | More SQL conflicts, reduced gateway limits | SQL remains authoritative, recreate caches from owner data |
| Inventory service or DB down | Reservation timeout queues release, allocation uncertainty stays pending | Recover, apply fences, retry allocation or escalate REVIEW |
| Payment dies before commit | No debit, inbox or result survives | Redelivery posts once or observes void fence |
| Payment dies after commit | Debit and result durable, UI can show pending | Relay publishes, inbox suppresses duplicate, reverse if deadline won |
| Payment DB down or commit acknowledgement lost | Unknown debit, no fabricated decline | Retry by operation identity after recovery, reconcile journal |
| Notification service or DB down | Confirmed order without receipt | Consume backlog or backfill terminal Order facts, unique receipt |
| Replay or its DB down | No timeline or chaos actions, checkout unaffected | Rebuild index, reconnect from cursor, expire stale actions |
| Broker record aged out | Projection or consumer gap | Backfill from owner history and stored commands under original IDs, verify before resetting offsets |
| Tracing backend down | Missing spans | Bounded exporter drops telemetry, durable events still explain decisions |
| Hot wallet, lock storm or poison record | Throttling, lag or stuck saga | Bound retries, isolate partition, quarantine deterministic defects, alert on age |
| Database failover with possible data loss | Prior published facts may disagree with restored state | Freeze affected writes, compare durable logs and backups, reconcile before reopening |

Production durability assumes synchronous replicated SQL commits, fenced primary promotion, durable Kafka quorum, tested point-in-time recovery and no acknowledged data loss. Single-node Compose cannot offer these guarantees. A total storage loss exceeds ordinary saga recovery.

## 9. Observability

**One checkout trace.** Start a fresh trusted root at Gateway on checkout. Persist its context on Order, carry W3C traceparent through event metadata and Kafka headers and create producer, consumer, SQL, timer and compensation spans under the same trace ID. Restore context before scheduled work. For Kafka batches create a processing span per record. Link separate duplicate HTTP, operator and read traces to the original. Keep orderId as the durable lookup when tracing is sampled or split by long delays. Never promise one complete trace after retention expiry. Use [W3C Trace Context](https://www.w3.org/TR/trace-context/).

Send OTLP to Collector and Tempo. Prometheus scrapes Micrometer histograms and counters, Grafana links exemplar traces to timelines. Sample 100% locally and use a measured production sampling budget with error retention where available. Never label Prometheus series by order, wallet, trace or user ID.

| Dashboard | Signals | Initial alert |
|---|---|---|
| Checkout | nexus_accept_seconds, accepted_total, HTTP 5xx, saturation | p95 >0.120 s for 5 min or 5xx >1% for 5 min with traffic |
| Sagas | nexus_finality_seconds, active by state, oldest timer overdue, compensations by reason, review count | healthy-path p95 >2 s for 10 min, timer >10 s overdue or any new REVIEW |
| Delivery | oldest outbox age, lag age by group, inbox duplicates, DLT count | unsent >5 s for 2 min, lag >30 s, any DLT |
| Correctness | imbalance count, account drift, negative free stock, orphan hold age, last audit timestamp | any mismatch immediately, minute audit stale >3 min |
| Infrastructure | JVM GC, pool waits, SQL locks, broker ISR, Redis failures, SSE disconnects | pool >90% for 5 min, disk >75%, under-replicated partitions sustained 2 min |

Example p95 expression uses the gateway histogram.

```promql
histogram_quantile(0.95, sum by (le) (rate(nexus_accept_seconds_bucket[5m])))
```

Emit structured JSON with redaction at source. Example abbreviated identifiers below are for display only.

```json
{"timestamp":"2026-12-19T12:00:00.100Z","level":"INFO","service":"order","traceId":"4bf92f3577b34da6a3ce929d0e0e4736","spanId":"00f067aa0ba902b7","requestId":"req-42","orderId":"20000000-0000-4000-8000-000000000001","messageId":"00000000-0000-4000-8000-000000000003","seq":2,"from":"RESERVING","to":"DEBITING","attempt":0,"durationMs":8}
```

Log transitions after commit. Include tenant pseudonym, cause ID, partition and offset where applicable. Exclude bearer tokens, raw keys, full event payloads and sensitive wallet details.

## 10. Capacity and performance

**Sizing hypothesis, not benchmark results.** Assume 1,000 accepted orders/s sustained, one line, distinct wallets, distributed SKUs, healthy path, one receipt and no retries. Track read traffic separately. Measure at Gateway from receipt through response write, plus client latency from k6. A fast error is excluded from success latency and counted against availability.

| Work per successful order | Rate at target |
|---|---|
| Four Order commits, two Inventory, one Payment, one Notification | 8,000 domain transactions/s before relay, inbox-only and indexing work |
| Four OE, three commands, three participant results, one NE | 11,000 Kafka records/s and 11,000 Replay index deliveries/s |
| Two ledger entries and one transfer | 2,000 entries/s and 1,000 transfers/s |
| Eight durable domain facts | 691.2 million facts/day at continuous peak |
| 1.5 kB mean encoded Kafka record | 16.5 MB/s logical ingress, 49.5 MB/s replicated writes before compression |
| 48 partitions on busiest OE topic | about 83 records/s per partition on average |

At that continuous peak, 3 command records × 7 days + 3 results × 14 + 4 Order facts × 30 + 1 receipt × 14 = 197 record-days per order/s. At 1.5 kB per record this is approximately **25.5 TB logical Kafka retention**, 76.6 TB with three replicas before compression and headroom. At 1 kB per domain fact, SQL history alone adds 691 GB/day before indexes, projections, outbox, inbox, WAL and replicas. Replay copying all envelopes adds another 1.43 TB/day. Keep a short hot timeline window, archive facts, compact old deduplication data only with business fences, and measure actual encoded sizes. A laptop demonstration is a short burst with reduced retention.

Budget 10 ms Gateway auth and routing, 15 ms network and serialization, 15 ms validation and price read, 45 ms transactional work, 15 ms response and 20 ms contingency. These are engineering budgets. Only the end-to-end distribution validates p95. At a hypothetical 50 ms mean, Little's law implies 50 concurrent acceptance requests. Begin with 3 Gateway, 6 Order, 4 Inventory, 4 Payment, 2 Notification and 6 Replay replicas, 8 consumer workers each where applicable. These are benchmark starting points. Cap total SQL connections to measured server capacity via pooling. Scale by lag age, pool wait and CPU.

- Partition Order by orderId, Payment by tenant and wallet affinity with co-located escrow, Inventory by tenant or fulfillment region so all lines share a transaction. Do not casually shard a cart across stock databases. That would require another reservation protocol. Preserve global checkout uniqueness through deterministic routing or a tenant-local directory before splitting Order.
- Hot SKUs serialize at the stock row. Measure a Zipf workload and split into bounded stock buckets only with an explicit total-supply invariant. A single hot wallet is deliberately serialized. Backpressure is safer than overdraft.
- Batch relay acknowledgements and Replay inserts, isolate analytics, partition high-volume tables by stable identity where uniqueness permits, and use time partitions for disposable data. Avoid time partitioning that breaks stream sequence uniqueness.
- Cache price display for 30 s with revision, stock display for 1 s with asOf and terminal summaries for 5 min with tenant keys. Invalidate on facts. Validate price on acceptance. Read wallets, holds, saga decisions and read-after-write status from owners. Use ETags and SSE to reduce polling. Never authorize a debit from a cache.

## 11. Verification strategy

Every asynchronous test waits for observable conditions with a deadline and prints the event graph, offsets, journal and thread diagnostics on failure. Use a virtual clock for decision tests and real broker redelivery for integration tests.

| Layer | Exercise | Pass condition |
|---|---|---|
| Unit and property | JUnit 5, jqwik generated permutations of duplicate results, timeouts, cancel, failures and restarts | terminal states absorbing, no allocation and refund together, same prefix and policy produce same decisions |
| Persistence | Testcontainers PostgreSQL with Flyway and runtime roles | failed append rolls back head, stale writers lose, journal trigger rejects one leg, unbalanced amounts and same-account entries, immutable tables deny edits |
| Messaging | Testcontainers Kafka, PostgreSQL, Redis, Toxiproxy | fail between SQL commit and offset acknowledgement, and between broker acknowledgement and relay mark. Same IDs, one effect, no missing output |
| Contracts | OpenAPI validation, JSON Schema compatibility, historical fixtures and producer/consumer tests | old events upcast, extra fields tolerated, unsupported decision types quarantined, old policy replay unchanged |
| Security | cross-tenant IDs, wrong audience, expired JWT, role changes, forged headers and production profile | no data leaks, controls absent in production, key replay still authorized |
| Debugger | fixed-head replay, dropped SSE connection, missing source, concurrent arrivals, simulation repeated twice | no cursor gaps, partial graph labeled, identical normalized branch, zero live writes or business publications |
| End to end | React browser test with the scripted demonstration | visuals match SQL and event evidence, actual balance unchanged by simulation |

### Race tests with hard assertions

- Seed 100 units and submit 1,000 distinct one-unit holds from a barrier, with funded wallets and no artificial timeout. Repeat with Redis stopped and with leases expiring. Exactly 100 holds succeed, 900 reject, minimum free ≥0. Allocate or release all. For a two-line cart with one missing SKU verify no partial hold.
- Seed one wallet with 10,000 cents, issue 1,000 independent debits of 100 cents against unique orders, then replay all messages with both identical and fresh delivery IDs. Exactly 100 debits, 900 declines, zero wallet balance, 200 debit legs, excluding funding. Reverse every success concurrently twice. Expect 100 refunds and original balance. Check all audit queries.
- Submit 100 concurrent HTTP requests with one key and body. Expect one ID and one root event. Change quantity with the same key and expect 409. Race cancel against WalletDebited at a barrier. The only valid outcomes are confirmed with a single charge or cancelled with zero net charge and fully released stock.
- Deliver ReleaseStock before ReserveStock and ReverseDebit before DebitWallet, including after inbox cleanup. Assert the fences survive. Lose an allocation acknowledgement and assert zero refunds until definitive sealed rejection.

### Payment crash test

Use an isolated Payment container with a deterministic test barrier. Stop the process once after wallet update before commit, once after commit before publication, once after publish before outbox mark and once before consumer acknowledgement. Restart against the same volumes and group. Run each case with the timer both winning and losing. Re-submit original checkout keys for uncertain HTTP responses. Compare the set of all accepted IDs with terminal IDs after recovery. Require no missing or duplicate orders, no unresolved REVIEW in these injected recoverable cases, one receipt per terminal order, at most one debit and one refund per ID, zero net charge for cancellations, correct stock and zero audit discrepancies. Capture trace links and event histories as CI artifacts.

### k6 workload and reporting

Use open arrival rates, preallocated VUs and unique checkout identities. Seed sufficient inventory and wallets, rotate JWTs outside measured calls, disable demo faults for baseline and monitor the load generator. Record commit, machine types, broker settings, payload sizes, seed, test duration, successful throughput, p50/p95/p99, dropped iterations, error classes, lag and drain time.

| Scenario | Shape | Gate |
|---|---|---|
| Smoke | 10/s for 60 s plus GET and receipt checks | all accepted IDs reconcile |
| Steady | 2 min warmup, 1,000/s for 10 min plus 200 status reads/s | acceptance p95 <120 ms, p99 <300 ms, unexpected failures <0.1%, zero dropped iterations, healthy finality p95 <2 s |
| Spike | 1,000 → 2,000/s for 60 s then 500/s | bounded backlog, explicit throttling, drain within 2 min |
| Contention | 80% of requests for one SKU, 10% duplicate keys, one shared wallet cohort | zero inventory and ledger violations, report throughput separately |
| Recovery | 300/s, cut Payment for 15 s and Kafka for 20 s separately | pending state visible, all accepted IDs reconcile after drain |
| Soak | 250/s for 2 h | stable heap, SQL wait, lag and disk growth within measured budget |

Use a separate verification reader for completion latency from OrderAccepted to terminal commit, including unresolved orders in the denominator. Fail a run with missing finality data. Publish raw results and distinguish expected business rejections from infrastructure errors.

## 12. Repository and delivery

```text
nexus/
  README.md
  settings.gradle.kts
  build.gradle.kts
  gradlew, gradlew.bat, gradle/wrapper/
  services/
    gateway/
    order/
    inventory/
    payment/
    notification/
    replay/
  libs/
    contracts/                 # generated wire types and fixtures
    saga-core/                 # pure Java evolve, decide, versioned policies
    messaging/                 # inbox, outbox and trace plumbing
    test-support/              # containers and fault barriers
  contracts/
    openapi/
    events/v1/
  ui/                          # React, TypeScript, SSE client
  infra/
    compose.yaml
    compose.demo.yaml
    postgres/                  # database and role bootstrap
    kafka/                     # topics, groups and ACL provisioning
    oidc/
    otel/
    prometheus/
    tempo/
    grafana/
  tests/
    e2e/
    chaos/
    load/k6/
  docs/
    architecture.md
    decisions/
    runbooks/
    demo/
    benchmarks/
  .github/workflows/
    verify.yml
    recovery.yml
    release.yml
```

Use a Gradle multi-project build and Java 21 toolchain. Each service owns its Dockerfile, Spring configuration, tests and src/main/resources/db/migration directory. Share serialization, infrastructure and the pure Order policy with Replay. Keep domain repositories and entity classes private. Use Spring Cloud Gateway reactive routing, Spring MVC and JDBC for transactional handlers, Spring Kafka, Flyway, Resilience4j, Micrometer and OpenTelemetry. Explicit SQL makes lock order, append checks and ledger posting visible in review.

### Compose topology

| Group | Containers and startup contract |
|---|---|
| Data | postgres with five application databases, redis, single KRaft kafka, topic-init and local OIDC issuer with isolated storage. Named volumes and health checks |
| Application | six services, migration jobs under separate credentials, seed runner after successful migrations, UI reverse proxy to Gateway |
| Observability | otel-collector, prometheus, tempo, grafana with provisioned dashboards and alert rules |
| Demo override | synthetic users, fixture balances, single workers for deterministic faults, restart on failure, private hook network, disabled outside demo |
| Load profile | k6 plus reconciler, separate benchmark tenant, reduced trace sampling |

Expose UI on localhost:3000, Gateway on localhost:8080, issuer on localhost:8180 and Grafana on localhost:3001. Bind databases and broker internally. Use pinned images and local secrets excluded from Git. The application retries dependency startup even after health checks. Readiness checks ability to serve local work, liveness checks process health. Avoid cascading restarts during broker failure. Proposed run command from repository root is `docker compose -f infra/compose.yaml -f infra/compose.demo.yaml --profile demo up --build --wait`. This is a design contract for the future repository.

### GitHub Actions

| Trigger | Jobs and gates | Output |
|---|---|---|
| Pull request | wrapper validation, formatting, compilation, unit/property, ArchUnit, UI typecheck and tests, backward schema checks, secret and dependency scans | reports and contract diff |
| Pull request integration | Testcontainers matrix, migration from preceding release, service contracts, Compose smoke and browser demo | JUnit, screenshots and failure timelines |
| Scheduled or manual | chaos matrix, concurrent invariants, k6 on isolated fixed runners | benchmark JSON, dashboards and reconciler evidence |
| Tagged release | repeat required checks, build non-root images, scan, generate SBOM, sign and publish by digest | immutable manifest with schema and policy versions |
| Deployment | expand-only migration, compatible readers before producers, canary, observe lag and invariants, promote with environment approval | rollback image digest and event-compatible recovery instructions |

A rollback must still read already-written facts. Prefer forward fixes if a previous binary cannot understand the new event. Never roll back a journal by deleting entries. Limit workflow permissions and keep publishing credentials out of untrusted pull requests.

**README outline.** Lead with the 60-second GIF and an invariant panel. Include prerequisites, one-command start and demo credentials for synthetic data, architecture and saga diagrams, the crash walkthrough, API examples, decisions and rejected alternatives, debugger semantics, failure runbooks, test commands, reproducible load environment and actual results, limitations and safe shutdown. Mark unmeasured cells “pending measurement.” Include trace and audit screenshots from the same run.

## 13. Trade-offs and interview preparation

| Decision | Alternative considered | Reason and cost |
|---|---|---|
| Orchestrated saga | Choreographed reactions | One owner explains cancellation and deadlines. Order becomes a critical coordination dependency. |
| Event-sourced Order with transactional views | Mutable status and logs only | Prefix reconstruction and policy comparison justify extra writes, version maintenance and retention. |
| Local transactions and compensation | Distributed two-phase commit | Participants recover independently. Temporary inconsistency and unresolved cases are explicit. |
| Prepaid transfer to escrow | External PSP authorization/capture | Reproducible debit and reversal with no external credentials. A PSP would need stable provider keys, authenticated webhooks, unknown-outcome lookup and settlement reconciliation. |
| SQL authority plus Redis leases | Redis-only inventory or SQL alone | SQL fences protect safety. Redis adds operational cost and should be removed if measured contention does not improve. |
| Polling outbox | CDC | Easy local setup and visible failure points. Polling creates write amplification and broker waits in the relay pool. |
| Kafka plus SQL event store | Kafka alone | Efficient aggregate lookup, atomic version checks and independent replay retention at the cost of duplicate storage. |
| SSE with HTTP controls | WebSocket | Native cursor semantics and simple one-way events. Limited bidirectional interaction and reconnect work remain. |
| Pure simulated branches | Republish history into live handlers | Deterministic, isolated comparisons with explicit model limits. Simulation cannot prove the behavior of a real outage. |
| Durable in-app receipt | SMTP or SMS | Unique local delivery is demonstrable. External delivery needs provider deduplication or accepts duplicate sends. |

### Ten interview questions

1. **Where does checkout become durable?** At the Order database commit containing the accepted event, status, timer, outbox and HTTP result. A disconnected client can recover the same ID even if Kafka has not seen a record.
2. **Can you promise exactly once?** I can promise one local effect per business operation under the stated durability assumptions. A broker acknowledgement followed by a crash can duplicate delivery. Inbox IDs and order-scoped journal uniqueness cover different duplicate classes.
3. **How can cancellation win when the debit already committed?** Order serializes its deadline and debit reply. If the deadline wins, Payment finds the debit and posts its inverse. If reversal reaches Payment first, VOIDED prevents a later charge.
4. **Why not refund immediately when allocation times out?** Inventory may already have handed off the stock. A blind refund gives away goods. Retry allocation by order ID and require durable non-allocation evidence before refunding.
5. **What if Redis grants two reservations?** Neither lease authorizes inventory consumption. The SQL predicate and version serialize competing holds. One writer must reread and can reject when free stock is exhausted.
6. **Does a zero-sum ledger prevent double spending?** Two unauthorized debits could both balance. Wallet locking, conditional updates and unique debit identities enforce spending limits. Reconciliation also compares each balance to its entries.
7. **How do you replay after the business rules change?** Historical folding reads facts with compatible upcasters. A what-if run loads the pinned policy, virtual clock, seed and declared assumptions. A different rule version must be labeled as a separate experiment.
8. **What establishes the order of events from different services?** Each aggregate has its own sequence and each result references its command. The UI presents the causal graph and Order's observation sequence. Timestamps alone cannot establish causality.
9. **What will saturate first at 1,000 orders/s?** That depends on skew. One hot SKU serializes stock updates. Distributed traffic can saturate Order WAL, outbox reads or Replay ingestion. Compare lock waits, WAL bytes, broker lag and pool saturation before adding replicas.
10. **How do you prove the debugger cannot charge a customer?** It folds immutable records with a pure library and simulated participants. Its service identity has no business producer permissions. Architecture tests ban live adapters, and integration tests compare business tables and publications before and after a branch.

**Acceptance criterion.** From one order ID, a reviewer should be able to reconstruct each decision, locate the supporting participant facts, distinguish pending work from a failed operation, prove the final stock and wallet effects, and run a different outcome without changing a single live business record.

