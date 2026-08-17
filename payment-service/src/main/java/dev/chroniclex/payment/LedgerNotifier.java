package dev.chroniclex.payment;

import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class LedgerNotifier {
  private final JdbcClient jdbc;
  private final RestClient ledger;
  public LedgerNotifier(JdbcClient jdbc,@Value("${chronicle.ledger-url:http://localhost:8082}") String ledgerUrl) {
    this.jdbc=jdbc; this.ledger=RestClient.builder().baseUrl(ledgerUrl).build();
  }
  public void bestEffortNotify(UUID paymentId) {
    jdbc.sql("SELECT payload::text,traceparent FROM payment.payment_outbox WHERE event_type='payment.captured' AND payload->'payload'->>'paymentId'=:id")
      .param("id",paymentId.toString()).query((rs,n)->new Row(rs.getString(1),rs.getString(2))).optional().ifPresent(row->{
        try { ledger.post().uri("/internal/ledger/events").header("traceparent",row.traceparent()).contentType(org.springframework.http.MediaType.APPLICATION_JSON).body(row.payload()).retrieve().toBodilessEntity(); }
        catch(RuntimeException ignored) { /* The durable Redpanda path remains authoritative. */ }
      });
  }
  record Row(String payload,String traceparent) {}
}
