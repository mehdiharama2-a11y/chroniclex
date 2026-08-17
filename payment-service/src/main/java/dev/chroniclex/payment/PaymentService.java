package dev.chroniclex.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.chroniclex.events.EventEnvelope;
import java.math.BigDecimal;
import java.util.Locale;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import static org.springframework.http.HttpStatus.NOT_FOUND;

@Service
public class PaymentService {
  private final JdbcClient jdbc;
  private final ObjectMapper json;
  public PaymentService(JdbcClient jdbc, ObjectMapper json) { this.jdbc = jdbc; this.json = json; }

  @Transactional
  public PaymentView create(UUID commandId, String traceparent, String reference, BigDecimal amount, String currency) {
    var existing = jdbc.sql("SELECT result_id FROM payment.processed_commands WHERE command_id=:id")
        .param("id", commandId).query(UUID.class).optional();
    if (existing.isPresent()) return get(existing.get());

    UUID paymentId = UUID.randomUUID();
    String normalizedCurrency = currency.toUpperCase(Locale.ROOT);
    jdbc.sql("INSERT INTO payment.payments(id,payment_reference,amount,currency,status) VALUES (:id,:ref,:amount,:currency,'CAPTURED')")
        .param("id", paymentId).param("ref", reference).param("amount", amount)
        .param("currency", normalizedCurrency).update();
    EventEnvelope event = EventEnvelope.root("payment.requested", "payment-service",
        json.createObjectNode().put("paymentId", paymentId.toString()).put("paymentReference", reference)
            .put("amount", amount.toPlainString()).put("currency", normalizedCurrency));
    String trace = validTraceparent(traceparent) ? traceparent : newTraceparent();
    append(event, trace);
    append(event.caused("payment.captured", "payment-service",
        json.createObjectNode().put("paymentId", paymentId.toString()).put("paymentReference", reference)
            .put("amount", amount.toPlainString()).put("currency", normalizedCurrency)), trace);
    jdbc.sql("INSERT INTO payment.processed_commands(command_id,result_id) VALUES (:command,:payment)")
        .param("command", commandId).param("payment", paymentId).update();
    return new PaymentView(paymentId, reference, amount, normalizedCurrency, "CAPTURED");
  }

  public PaymentView get(UUID id) {
    return jdbc.sql("SELECT id,payment_reference,amount,currency,status FROM payment.payments WHERE id=:id")
        .param("id", id).query((rs, n) -> new PaymentView(rs.getObject("id", UUID.class),
            rs.getString("payment_reference"), rs.getBigDecimal("amount"), rs.getString("currency"),
            rs.getString("status"))).optional().orElseThrow(() -> new ResponseStatusException(NOT_FOUND));
  }

  private String write(EventEnvelope event) {
    try { return json.writeValueAsString(event); }
    catch (Exception error) { throw new IllegalStateException("Cannot serialize event", error); }
  }

  private void append(EventEnvelope event, String traceparent) {
    jdbc.sql("INSERT INTO payment.payment_outbox(event_id,correlation_id,event_type,payload,traceparent) VALUES (:event,:correlation,:type,CAST(:payload AS jsonb),:trace)")
        .param("event", event.eventId()).param("correlation", event.correlationId())
        .param("type", event.eventType()).param("payload", write(event)).param("trace", traceparent).update();
  }
  private boolean validTraceparent(String value) { return value != null && value.matches("^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$"); }
  private String newTraceparent() { return "00-"+UUID.randomUUID().toString().replace("-","")+"-"+UUID.randomUUID().toString().replace("-","").substring(0,16)+"-01"; }
}
