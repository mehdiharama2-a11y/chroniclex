# Guarantees and limits

## Demonstrated guarantees

- payment and outbox commit atomically;
- Redpanda delivery is at least once and ledger effects are idempotent;
- recorded history is append-only for the runtime role and hash-verifiable;
- replay is pure, causal, deterministic, and independent of arrival order;
- duplicate events cannot create duplicate reducer effects;
- ledger balance, currency, refund, transition, and orphan invariants are checked;
- fault scenarios are deterministic from a declared seed;
- Copilot citations are rejected unless they reference supplied evidence, and it cannot execute actions.

## Limits

- one payment/ledger flow, one currency per transaction, no settlement network;
- a single-node Redpanda demo is not a production Kafka cluster;
- partition chains detect mutation but do not provide external notarization;
- controlled corruption uses a separate privileged demo connection and must be disabled outside demonstrations;
- the offline Copilot provider is an evidence-grounded baseline, not a claim of autonomous root-cause resolution;
- performance claims require the dedicated benchmark protocol and are not inferred from CI timings.
