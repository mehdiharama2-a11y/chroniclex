package dev.chroniclex.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class EventEnvelopeTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test void childPreservesCorrelationAndReferencesItsCause() {
    EventEnvelope root = EventEnvelope.root("payment.requested", "payment-service", json.createObjectNode());
    EventEnvelope child = root.caused("ledger.posted", "ledger-service", json.createObjectNode());
    assertThat(child.correlationId()).isEqualTo(root.correlationId());
    assertThat(child.causationId()).isEqualTo(root.eventId());
    assertThat(child.eventId()).isNotEqualTo(root.eventId());
  }

  @Test void invalidEnvelopeIsRejectedBeforePublication() {
    assertThatThrownBy(() -> EventEnvelope.root(" ", "payment-service", json.createObjectNode()))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
