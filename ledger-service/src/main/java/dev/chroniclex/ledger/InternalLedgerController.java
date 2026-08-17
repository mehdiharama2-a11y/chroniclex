package dev.chroniclex.ledger;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/ledger/events")
public class InternalLedgerController {
  private final LedgerEventConsumer consumer;
  public InternalLedgerController(LedgerEventConsumer consumer){this.consumer=consumer;}
  @PostMapping @ResponseStatus(HttpStatus.ACCEPTED)
  void accept(@RequestBody String raw,@RequestHeader(value="traceparent",required=false) String traceparent){
    consumer.process(raw,traceparent==null?"00-00000000000000000000000000000000-0000000000000000-00":traceparent);
  }
}
