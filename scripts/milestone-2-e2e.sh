#!/usr/bin/env sh
set -eu

api_url="${PAYMENT_API_URL:-http://localhost:8081}"
reference="m2-$(date +%s)"
command_id="$(cat /proc/sys/kernel/random/uuid)"

docker compose stop redpanda >/dev/null
response="$(curl --fail --silent "$api_url/api/payments" \
  -H 'content-type: application/json' -H "Command-Id: $command_id" \
  -d "{\"paymentReference\":\"$reference\",\"amount\":\"125.50\",\"currency\":\"USD\"}")"
payment_id="$(printf '%s' "$response" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
[ -n "$payment_id" ]

pending="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc \
  "SELECT count(*) FROM payment.payment_outbox WHERE payload->'payload'->>'paymentId'='$payment_id' AND published_at IS NULL")"
[ "$pending" = "2" ] || { echo "Payment/outbox transaction was not retained while Redpanda was down" >&2; exit 1; }

docker compose start redpanda >/dev/null
attempt=0
until [ "$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT count(*) FROM ledger.postings WHERE payment_id='$payment_id'")" = "1" ]; do
  attempt=$((attempt + 1)); [ "$attempt" -lt 45 ] || { echo "Outbox was not eventually delivered" >&2; exit 1; }; sleep 1
done

payload="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc \
  "SELECT payload::text FROM payment.payment_outbox WHERE payload->'payload'->>'paymentId'='$payment_id' AND event_type='payment.captured'")"
correlation="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc \
  "SELECT correlation_id FROM payment.payment_outbox WHERE payload->'payload'->>'paymentId'='$payment_id' AND event_type='payment.captured'")"
printf '%s\n%s\n' "$payload" "$payload" | docker compose exec -T redpanda \
  rpk topic produce chronicle.events.v1 -X brokers=localhost:9092 -k "$correlation" >/dev/null
sleep 3

postings="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT count(*) FROM ledger.postings WHERE payment_id='$payment_id'")"
entries="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT count(*) FROM ledger.entries e JOIN ledger.postings p ON p.id=e.posting_id WHERE p.payment_id='$payment_id'")"
inbox="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT count(*) FROM ledger.consumer_inbox WHERE payload->'payload'->>'paymentId'='$payment_id'")"
[ "$postings" = "1" ] && [ "$entries" = "2" ] && [ "$inbox" = "1" ] || {
  echo "Duplicate delivery changed business state: postings=$postings entries=$entries inbox=$inbox" >&2; exit 1;
}

echo "Milestone 2 passed: durable outbox, eventual publish, two redeliveries, one business effect ($payment_id)"
