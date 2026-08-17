package dev.chroniclex.events;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record EventEnvelope(
    UUID eventId,
    String eventType,
    int schemaVersion,
    UUID correlationId,
    UUID causationId,
    String producer,
    Instant occurredAt,
    JsonNode payload) {

  public EventEnvelope {
    Objects.requireNonNull(eventId, "eventId");
    requireText(eventType, "eventType");
    if (schemaVersion < 1) throw new IllegalArgumentException("schemaVersion must be positive");
    Objects.requireNonNull(correlationId, "correlationId");
    requireText(producer, "producer");
    Objects.requireNonNull(occurredAt, "occurredAt");
    Objects.requireNonNull(payload, "payload");
  }

  public static EventEnvelope root(String type, String producer, JsonNode payload) {
    UUID eventId = UUID.randomUUID();
    return new EventEnvelope(eventId, type, 1, UUID.randomUUID(), null, producer, Instant.now(), payload);
  }

  public EventEnvelope caused(String type, String nextProducer, JsonNode nextPayload) {
    return new EventEnvelope(UUID.randomUUID(), type, 1, correlationId, eventId, nextProducer, Instant.now(), nextPayload);
  }

  private static void requireText(String value, String field) {
    if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " is required");
  }
}
