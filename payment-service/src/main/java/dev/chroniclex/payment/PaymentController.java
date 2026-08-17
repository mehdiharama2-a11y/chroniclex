package dev.chroniclex.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.chroniclex.events.EventEnvelope;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import java.util.Locale;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/payments")
public class PaymentController {
  private final ObjectMapper json;
  public PaymentController(ObjectMapper json) { this.json = json; }

  @PostMapping
  @ResponseStatus(HttpStatus.ACCEPTED)
  EventEnvelope request(@Valid @RequestBody PaymentRequest request) {
    var payload = json.createObjectNode()
        .put("paymentReference", request.paymentReference())
        .put("amount", request.amount().toPlainString())
        .put("currency", request.currency().toUpperCase(Locale.ROOT));
    return EventEnvelope.root("payment.requested", "payment-service", payload);
  }

  record PaymentRequest(@NotBlank String paymentReference,
                        @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
                        @NotBlank String currency) {}
}
