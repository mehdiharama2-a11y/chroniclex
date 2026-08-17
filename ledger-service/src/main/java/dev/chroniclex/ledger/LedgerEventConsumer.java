package dev.chroniclex.ledger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.chroniclex.events.EventEnvelope;
import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class LedgerEventConsumer {
  private final JdbcClient jdbc;
  private final ObjectMapper json;
  public LedgerEventConsumer(JdbcClient jdbc, ObjectMapper json) { this.jdbc = jdbc; this.json = json; }

  @KafkaListener(topics = "chronicle.events.v1", groupId = "chroniclex-ledger-v1")
  @Transactional
  public void consume(ConsumerRecord<String,String> record) {
    String raw=record.value();
    var traceHeader=record.headers().lastHeader("traceparent");
    String traceparent=traceHeader==null?"00-00000000000000000000000000000000-0000000000000000-00":new String(traceHeader.value(),java.nio.charset.StandardCharsets.UTF_8);
    process(raw,traceparent);
  }

  @Transactional
  public void process(String raw,String traceparent) {
    EventEnvelope event = read(raw);
    if (!event.eventType().equals("payment.captured")) return;
    int claimed = jdbc.sql("INSERT INTO ledger.consumer_inbox(event_id,correlation_id,event_type,payload) VALUES (:id,:correlation,:type,CAST(:payload AS jsonb)) ON CONFLICT(event_id) DO NOTHING")
        .param("id", event.eventId()).param("correlation", event.correlationId())
        .param("type", event.eventType()).param("payload", raw).update();
    if (claimed == 0) return;

    JsonNode source = event.payload();
    UUID paymentId = UUID.fromString(source.path("paymentId").asText());
    BigDecimal amount = new BigDecimal(source.path("amount").asText());
    String currency = source.path("currency").asText();
    UUID postingId = UUID.randomUUID();
    jdbc.sql("INSERT INTO ledger.postings(id,payment_id,correlation_id,amount,currency,status) VALUES (:id,:payment,:correlation,:amount,:currency,'POSTED')")
        .param("id", postingId).param("payment", paymentId).param("correlation", event.correlationId())
        .param("amount", amount).param("currency", currency).update();
    jdbc.sql("INSERT INTO ledger.entries(posting_id,account_code,side,amount,currency) VALUES (:id,'CASH','DEBIT',:amount,:currency),(:id,'MERCHANT_PAYABLE','CREDIT',:amount,:currency)")
        .param("id", postingId).param("amount", amount).param("currency", currency).update();
    EventEnvelope requested = event.caused("ledger.posting.requested", "ledger-service",
        json.createObjectNode().put("postingId", postingId.toString()).put("paymentId", paymentId.toString()));
    append(requested,traceparent);
    append(requested.caused("ledger.posted", "ledger-service",
        json.createObjectNode().put("postingId", postingId.toString()).put("paymentId", paymentId.toString())
            .put("debits", amount.toPlainString()).put("credits", amount.toPlainString()).put("currency", currency)),traceparent);
    jdbc.sql("UPDATE ledger.consumer_inbox SET processed_at=now() WHERE event_id=:id")
        .param("id", event.eventId()).update();
  }

  private void append(EventEnvelope event,String traceparent) {
    jdbc.sql("INSERT INTO ledger.ledger_outbox(event_id,correlation_id,event_type,payload,traceparent) VALUES (:id,:correlation,:type,CAST(:payload AS jsonb),:trace)")
        .param("id", event.eventId()).param("correlation", event.correlationId())
        .param("type", event.eventType()).param("payload", write(event)).param("trace",traceparent).update();
  }
  private EventEnvelope read(String raw) {
    try { return json.readValue(raw, EventEnvelope.class); }
    catch (Exception error) { throw new IllegalArgumentException("Invalid event envelope", error); }
  }
  private String write(EventEnvelope event) {
    try { return json.writeValueAsString(event); }
    catch (Exception error) { throw new IllegalStateException("Cannot serialize event", error); }
  }
}
