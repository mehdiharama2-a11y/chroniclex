# Canonical business state hash v1

Java live state and Rust replay state must construct the same logical `PaymentState` projection and serialize it with RFC 8785 JSON Canonicalization Scheme before SHA-256.

Fields are exactly: `paymentReference`, `amount`, `currency`, `status`, `ledgerDebits`, `ledgerCredits`, `refundedAmount`, and `processedEventIds`. Money is a base-10 string with exactly two fractional digits. UUIDs are lowercase strings and sorted lexicographically. Technical timestamps, database row IDs, offsets, retry counters, and trace IDs are excluded.

The output hash is lowercase hexadecimal SHA-256 of the canonical UTF-8 bytes. A replay is deterministic only when two Rust runs and the Java live projection produce the same hash.
