package dev.chroniclex.ledger;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/postings")
public class LedgerController {
  private final JdbcClient jdbc;
  public LedgerController(JdbcClient jdbc) { this.jdbc = jdbc; }

  @GetMapping("/{paymentId}")
  PostingView get(@PathVariable UUID paymentId) {
    return jdbc.sql("SELECT id,payment_id,status FROM ledger.postings WHERE payment_id=:id")
        .param("id", paymentId).query((rs, n) -> new PostingView(rs.getObject("id", UUID.class),
            rs.getObject("payment_id", UUID.class), rs.getString("status"))).single();
  }
  record PostingView(UUID id, UUID paymentId, String status) {}
}
