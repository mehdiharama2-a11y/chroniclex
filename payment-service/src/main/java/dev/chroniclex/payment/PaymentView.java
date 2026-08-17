package dev.chroniclex.payment;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentView(UUID id, String paymentReference, BigDecimal amount, String currency, String status) {}
