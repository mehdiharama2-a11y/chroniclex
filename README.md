# ChronicleX — Distributed Systems Flight Recorder

ChronicleX records the causal path of a distributed financial transaction, verifies its append-only history, replays it deterministically, and injects reproducible failures to prove whether business invariants survive.

The system separates three identities: OpenTelemetry `traceId` observes technical execution, `correlationId` groups the business transaction, and `causationId` identifies the direct event cause. Traces aid diagnosis; the event store is the replay source of truth.

## Architecture

```mermaid
flowchart LR
  P[Payment Service] -->|HTTP / outbox| L[Ledger Service]
  P --> PO[(Payment outbox)]
  L --> LO[(Ledger inbox + outbox)]
  PO --> K[Redpanda: chronicle.events.v1]
  LO --> K
  K --> R[Rust Recorder]
  R --> E[(Append-only hash-chained event store)]
  E --> X[Rust Replay + Invariant Engine]
  X --> UI[Next.js causal dashboard]
  X --> AI[Read-only Incident Copilot]
```

## Demonstration

```bash
docker compose up --build -d --wait
./scripts/final-e2e.sh
```

Then open:

- dashboard: [http://localhost:3003](http://localhost:3003)
- Jaeger: [http://localhost:16686](http://localhost:16686)
- Chronicle API: [http://localhost:8090](http://localhost:8090)

The final script creates a payment, waits for four causal events, reconstructs state, runs a seeded duplicate scenario, verifies the partition chain, performs controlled corruption, proves verification fails, and requests a Copilot diagnosis whose citations are validated.

## Reliability model

ChronicleX promises **at-least-once delivery with idempotent business effects**, not exactly-once delivery.

- Payment and `payment.requested`/`payment.captured` outbox rows commit together.
- Publishers mark rows only after Redpanda acknowledges them.
- `correlationId` is the six-partition topic key; retention is explicitly seven days.
- Ledger claims the source `eventId` in `consumer_inbox` in the same transaction as its posting.
- A crash after broker delivery can cause redelivery, but not a second business effect.

Prove the outage and duplicate path independently:

```bash
./scripts/milestone-2-e2e.sh
```

## Verifiable recorder

The Rust Tokio/`rdkafka` recorder validates envelope v1, canonicalizes JSON with RFC 8785, and commits to PostgreSQL before synchronously confirming the Kafka offset. Each topic partition has a chain:

```text
event_hash = SHA256(previous_hash || canonical_event_bytes)
```

Both `event_id` and `(topic, partition, offset)` are unique. Conflicting content under the same event ID becomes an integrity violation. The runtime role has `INSERT`/`SELECT` only; PostgreSQL also rejects updates and deletes with a trigger.

Verify a partition:

```bash
RECORDER_DATABASE_URL=postgres://recorder_app:recorder_local@localhost:5434/chroniclex \
  cargo run -p chronicle-recorder -- verify --partition 0
```

## Deterministic replay and invariants

Replay performs no network calls or business writes. It validates one root, complete causes, correlation membership, supported schema versions, acyclicity, and transitions; then applies a stable topological order to pure reducers.

Checked invariants include balanced debit/credit totals, constant currency, refund not exceeding capture, deduplicated event consequences, no ledger posting before capture, no transition after terminal state, and no orphan event.

Java and Rust share [the canonical state contract](contracts/state-hash-v1.md) and fixtures. Java live projection, first Rust replay, and second Rust replay must produce the same lowercase SHA-256.

## Reproducible failures

YAML scenarios declare a seed and can inject duplication, delay, loss, reordering, crash-after-commit, consumer stop, and controlled recorded-event corruption. Example:

```bash
cargo run -p fault-injector -- \
  scenarios/duplicate-ledger-event.yml \
  contracts/fixtures/payment-completed-v1.json
```

## Dashboard and Copilot

The Next.js/Cytoscape UI focuses on correlations, causal graph, timeline, replay state/hash, invariants, chain verification, and controlled corruption. SSE refreshes live correlations.

The FastAPI Copilot receives an `IncidentBundle` and is read-only. Payloads/logs are untrusted data, automatic actions are forbidden, and any hypothesis citing an unknown event ID is rejected. Its provider is replaceable and the system remains fully functional without it. The evaluation set contains 20 incidents with known causes.

## Tests

```bash
mvn verify
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p fault-injector -- scenarios/duplicate-ledger-event.yml contracts/fixtures/payment-completed-v1.json
(cd dashboard && npm ci && npm test && npm run build)
(cd incident-copilot && pytest -q)
docker compose config --quiet
```

GitHub Actions separates Java contracts, Rust recorder/replay, database integrity, fault scenarios, dashboard build, Python evaluations, and Docker E2E/build checks.

## Documentation

- [Delivery semantics](docs/adr/001-delivery-semantics.md)
- [Event-store integrity](docs/adr/002-event-store-integrity.md)
- [Replay source of truth](docs/adr/003-replay-source-of-truth.md)
- [Guarantees and limitations](docs/guarantees-and-limits.md)
- [Canonical state hash](contracts/state-hash-v1.md)

No throughput claim is made yet. A future Criterion report must disclose hardware, event size, partitions, configuration, and measured P50/P95/P99.
