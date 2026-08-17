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
  public PaymentController(PaymentService payments) { this.payments = payments; }

  @PostMapping
  @ResponseStatus(HttpStatus.CREATED)
  PaymentView create(@RequestHeader("Command-Id") UUID commandId,
                     @Valid @RequestBody PaymentRequest request) {
    return payments.create(commandId, request.paymentReference(), request.amount(), request.currency());
  }

  @GetMapping("/{id}")
  PaymentView get(@PathVariable UUID id) { return payments.get(id); }

  record PaymentRequest(@NotBlank String paymentReference,
                        @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
                        @NotBlank String currency) {}
}
