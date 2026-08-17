package dev.chroniclex.payment;

import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class PaymentOutboxPublisher {
  private static final String TOPIC = "chronicle.events.v1";
  private final JdbcClient jdbc;
  private final KafkaTemplate<String, String> kafka;
  public PaymentOutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka) { this.jdbc = jdbc; this.kafka = kafka; }

  @Scheduled(fixedDelayString = "${chronicle.outbox-delay-ms:500}")
  public void publish() {
    List<Row> rows = jdbc.sql("SELECT event_id,correlation_id,payload::text FROM payment.payment_outbox WHERE published_at IS NULL AND available_at<=now() ORDER BY created_at LIMIT 50")
        .query((rs, n) -> new Row(rs.getObject("event_id", UUID.class), rs.getObject("correlation_id", UUID.class), rs.getString("payload"))).list();
    for (Row row : rows) {
      try {
        kafka.send(TOPIC, row.correlationId().toString(), row.payload()).get();
        jdbc.sql("UPDATE payment.payment_outbox SET published_at=now(),attempts=attempts+1,last_error=NULL WHERE event_id=:id AND published_at IS NULL")
            .param("id", row.eventId()).update();
      } catch (Exception error) {
        jdbc.sql("UPDATE payment.payment_outbox SET attempts=attempts+1,last_error=:error,available_at=now()+interval '1 second' WHERE event_id=:id")
            .param("id", row.eventId()).param("error", error.getMessage()).update();
      }
    }
  }
  record Row(UUID eventId, UUID correlationId, String payload) {}
}
