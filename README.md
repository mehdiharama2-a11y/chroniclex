# ChronicleX

ChronicleX is a distributed-systems flight recorder for financial transactions. It will capture causal event graphs, replay them deterministically, inject failures, and verify business invariants against observed and reconstructed state.

This repository is intentionally at **milestone 1**. It starts with two Java 21/Spring Boot services and a strict event envelope before adding replay, fault injection, visualization, or AI analysis.

## Current architecture

```mermaid
flowchart LR
  C[Client] --> P[Payment service :8081]
  P -->|causal HTTP prototype| L[Ledger service :8082]
  P -. next milestone .-> K[Redpanda / Kafka]
  L -. next milestone .-> K
  P -. next milestone .-> D[(PostgreSQL event store)]
  L -. next milestone .-> D
  K -. later milestone .-> R[Rust recorder and replay engine]
```

Every event carries:

- immutable `eventId`;
- shared `correlationId` for the complete transaction;
- `causationId` pointing to the direct parent event;
- event type and schema version;
- producer and occurrence time;
- typed JSON payload.

The shared module already tests that child events preserve the correlation ID and reference their exact cause.

## Run the milestone

```bash
mvn verify
docker compose up --build
```

Request a root event:

```bash
curl http://localhost:8081/api/payments \
  -H 'content-type: application/json' \
  -d '{"paymentReference":"demo-001","amount":125.50,"currency":"USD"}'
```

## Planned order

1. Persist payment and balanced ledger state; publish the envelope through Redpanda with OpenTelemetry context.
2. Implement the append-only, hash-verifiable event store.
3. Add the Rust recorder, deterministic replay, and invariant engine.
4. Add reproducible duplication, delay, loss, reordering, and worker-crash scenarios.
5. Build the Next.js causal graph and time-travel interface.
6. Add the Python anomaly service and evidence-citing diagnostic assistant last.

## Non-goals for milestone 1

Redpanda and PostgreSQL are provisioned but not yet wired into the services. There is no claim of deterministic replay, production ledger correctness, fault injection, dashboard, or AI yet. Those guarantees will only be documented after executable tests demonstrate them.
