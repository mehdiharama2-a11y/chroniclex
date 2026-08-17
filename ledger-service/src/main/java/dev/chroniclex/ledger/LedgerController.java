package dev.chroniclex.ledger;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.chroniclex.events.EventEnvelope;
import java.util.UUID;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/ledger")
public class LedgerController {
  private final ObjectMapper json;
  public LedgerController(ObjectMapper json) { this.json = json; }

  @PostMapping("/post")
  EventEnvelope post(@RequestBody EventEnvelope cause) {
    var payload = json.createObjectNode()
        .put("transactionId", UUID.randomUUID().toString())
        .put("balanced", true);
    return cause.caused("ledger.posted", "ledger-service", payload);
  }
}
