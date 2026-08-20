# Security model

ChronicleX treats recorded events, traces, runbooks, replay inputs, and AI output as untrusted evidence. The recorder database role is append-only. Administrative corruption is a controlled local fault experiment, not a public application feature.

Implemented controls include exact CORS origins, bounded request/replay/correlation sizes, capped SSE clients without historical catch-up, generic database errors, CSP/security headers, localhost-only published Docker ports, a 32-byte internal payment-to-ledger token, a separately protected corruption token, grounded AI citations, no automatic AI actions, copilot payload/output limits, and HTTPS-only remote AI providers.

Production must omit `ADMIN_DATABASE_URL` entirely, set random `CHRONICLE_INTERNAL_TOKEN` and `COPILOT_INTERNAL_TOKEN` values in a secret manager, use TLS and service-network policies, authenticate public write APIs at the edge, disable public fault-injection UI, and alert on integrity verification failures. `CHRONICLE_ADMIN_TOKEN` must exist only for an explicitly authorized fault drill and must be destroyed afterward.

The dashboard uses inline styles only because Cytoscape renders graph geometry dynamically; JavaScript remains protected by a nonce-based strict CSP.
