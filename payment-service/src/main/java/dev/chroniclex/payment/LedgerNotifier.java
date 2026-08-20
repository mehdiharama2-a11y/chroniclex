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
  private final String internalToken;
  public LedgerNotifier(JdbcClient jdbc,@Value("${chronicle.ledger-url:http://localhost:8082}") String ledgerUrl,@Value("${chronicle.internal-token}") String internalToken) {
    if(internalToken.getBytes(java.nio.charset.StandardCharsets.UTF_8).length<32)throw new IllegalStateException("CHRONICLE_INTERNAL_TOKEN must contain at least 32 bytes");
    this.jdbc=jdbc;this.internalToken=internalToken;this.ledger=RestClient.builder().baseUrl(ledgerUrl).build();
  }
  public void bestEffortNotify(UUID paymentId) {
    jdbc.sql("SELECT payload::text,traceparent FROM payment.payment_outbox WHERE event_type='payment.captured' AND payload->'payload'->>'paymentId'=:id")
      .param("id",paymentId.toString()).query((rs,n)->new Row(rs.getString(1),rs.getString(2))).optional().ifPresent(row->{
        try { ledger.post().uri("/internal/ledger/events").header("traceparent",row.traceparent()).header("X-Internal-Token",internalToken).contentType(org.springframework.http.MediaType.APPLICATION_JSON).body(row.payload()).retrieve().toBodilessEntity(); }
        catch(RuntimeException ignored) { /* The durable Redpanda path remains authoritative. */ }
      });
  }
  record Row(String payload,String traceparent) {}
}
