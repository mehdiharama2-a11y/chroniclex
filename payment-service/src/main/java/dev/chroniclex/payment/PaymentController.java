package dev.chroniclex.payment;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/payments")
public class PaymentController {
  private final PaymentService payments;
  private final LedgerNotifier ledger;
  public PaymentController(PaymentService payments,LedgerNotifier ledger) { this.payments = payments; this.ledger=ledger; }

  @PostMapping
  @ResponseStatus(HttpStatus.CREATED)
  PaymentView create(@RequestHeader("Command-Id") UUID commandId,
                     @RequestHeader(value="traceparent", required=false) String traceparent,
                     @Valid @RequestBody PaymentRequest request) {
    PaymentView payment=payments.create(commandId, traceparent, request.paymentReference(), request.amount(), request.currency());
    ledger.bestEffortNotify(payment.id());
    return payment;
  }

  @GetMapping("/{id}")
  PaymentView get(@PathVariable UUID id) { return payments.get(id); }

  record PaymentRequest(@NotBlank String paymentReference,
                        @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
                        @NotBlank String currency) {}
}
