package dev.chroniclex.ledger;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import jakarta.validation.constraints.Size;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/internal/ledger/events")
@Validated
public class InternalLedgerController {
  private final LedgerEventConsumer consumer;private final byte[] internalToken;
  public InternalLedgerController(LedgerEventConsumer consumer,@Value("${chronicle.internal-token}") String internalToken){if(internalToken.getBytes(StandardCharsets.UTF_8).length<32)throw new IllegalStateException("CHRONICLE_INTERNAL_TOKEN must contain at least 32 bytes");this.consumer=consumer;this.internalToken=internalToken.getBytes(StandardCharsets.UTF_8);}
  @PostMapping @ResponseStatus(HttpStatus.ACCEPTED)
  void accept(@RequestBody @Size(max=262144) String raw,@RequestHeader("X-Internal-Token") String token,@RequestHeader(value="traceparent",required=false) @Size(max=128) String traceparent){
    if(!MessageDigest.isEqual(internalToken,token.getBytes(StandardCharsets.UTF_8)))throw new ResponseStatusException(HttpStatus.UNAUTHORIZED,"Invalid internal credentials");
    consumer.process(raw,traceparent==null?"00-00000000000000000000000000000000-0000000000000000-00":traceparent);
  }
}
