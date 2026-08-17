# ADR 003 — Events, not traces, drive replay

OpenTelemetry `traceId` describes technical execution. `correlationId` groups a business transaction, and `causationId` links an event to its direct cause. W3C trace context is propagated over HTTP and Kafka headers but is excluded from canonical business state.

The append-only event store is the replay source of truth. Replay validates a causal DAG, performs a stable topological sort, applies pure reducers without network or database side effects, then verifies financial invariants.
