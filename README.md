# ChronicleX

ChronicleX is a distributed-systems flight recorder for financial transactions. It will capture causal event graphs, replay them deterministically, inject failures, and verify business invariants against observed and reconstructed state.

The repository currently implements **milestone 2**: two Java 21/Spring Boot services, a strict causal envelope, PostgreSQL transactional outboxes, Redpanda transport, and a deduplicating ledger inbox.

## Current architecture

```mermaid
flowchart LR
  C[Client] --> P[Payment service :8081]
  P -->|payment + outbox| D[(PostgreSQL)]
  P -->|payment.requested| K[Redpanda / Kafka]
  K -->|at-least-once| L[Ledger service :8082]
  L -->|inbox + posting + outbox| D
  L -->|ledger.posting.requested / ledger.posted| K
  K -. later milestone .-> R[Rust recorder and replay engine]
```

Every event carries:

- immutable `eventId`;
- shared `correlationId` for the complete transaction;
- `causationId` pointing to the direct parent event;
- event type and schema version;
- producer and occurrence time;
- typed JSON payload.

The shared module tests that child events preserve the correlation ID and reference their exact cause. Events use `correlationId` as their six-partition topic key, and the topic has an explicit seven-day retention policy.

## Delivery guarantee

ChronicleX does not claim exactly-once delivery. Its current guarantee is **at-least-once delivery with idempotent business effects**:

- payment state and `payment.requested` commit in one PostgreSQL transaction;
- an unpublished outbox row survives a Redpanda outage;
- publishers retry persisted rows and mark them only after broker acknowledgment;
- ledger claims `eventId` in `consumer_inbox` in the same transaction as its posting;
- duplicate transport deliveries therefore create one posting and two balanced entries.

## Run the milestone

```bash
mvn verify
docker compose up --build
./scripts/milestone-2-e2e.sh
```

Request a root event:

```bash
curl http://localhost:8081/api/payments \
  -H 'content-type: application/json' \
  -d '{"paymentReference":"demo-001","amount":125.50,"currency":"USD"}'
```

## Planned order

1. Implement the append-only, hash-verifiable Rust recorder and event store.
2. Build deterministic replay and invariant verification.
3. Add the Rust recorder, deterministic replay, and invariant engine.
4. Add reproducible duplication, delay, loss, reordering, and worker-crash scenarios.
5. Build the Next.js causal graph and time-travel interface.
6. Add the Python anomaly service and evidence-citing diagnostic assistant last.

## Non-goals for milestone 1

There is no claim of exactly-once transport, deterministic replay, production-grade ledger coverage, fault injection, dashboard, or AI yet. Those guarantees will only be documented after executable tests demonstrate them.
