# ADR 001 — At-least-once transport, idempotent effects

ChronicleX deliberately does not claim exactly-once delivery. PostgreSQL commits business state and an outbox row atomically. A publisher can deliver more than once when it crashes after broker acknowledgment but before marking the row. Consumers therefore claim `eventId` in a unique inbox within the same database transaction as the business effect.

This yields at-least-once transport with idempotent business effects. Kafka producer idempotence reduces duplicates within one producer session but is not the business guarantee.
