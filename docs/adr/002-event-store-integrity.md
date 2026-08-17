# ADR 002 — Partition hash chains

The recorder canonicalizes each validated envelope using RFC 8785 and computes `SHA256(previous_hash || canonical_event_bytes)`. Chains are independent per Kafka topic partition and writes serialize through a PostgreSQL advisory transaction lock.

`event_id` and `(topic, partition, offset)` are unique. An identical event ID is a duplicate; the same ID with different canonical content is an integrity violation. The application role cannot update or delete historical events, and a trigger rejects mutation as defense in depth. Controlled corruption is available only through the demo API's separate migration-role connection.
