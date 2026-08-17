#!/usr/bin/env sh
set -eu
api="${PAYMENT_API_URL:-http://localhost:8081}"
chronicle="${CHRONICLE_API_URL:-http://localhost:8090}"
copilot="${COPILOT_URL:-http://localhost:8001}"
command_id="$(cat /proc/sys/kernel/random/uuid)"
reference="final-$(date +%s)"
payment="$(curl --fail --silent "$api/api/payments" -H 'content-type: application/json' -H "Command-Id: $command_id" -d "{\"paymentReference\":\"$reference\",\"amount\":\"125.50\",\"currency\":\"USD\"}")"
payment_id="$(printf '%s' "$payment" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"

attempt=0
correlation=""
until [ -n "$correlation" ]; do
  correlation="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT correlation_id FROM recorder.recorded_events WHERE canonical_payload->'payload'->>'paymentId'='$payment_id' GROUP BY correlation_id HAVING count(*)>=4" 2>/dev/null || true)"
  attempt=$((attempt+1)); [ "$attempt" -lt 60 ] || { echo "Recorder did not persist the full causal chain" >&2; exit 1; }; sleep 1
done

replay="$(curl --fail --silent -X POST "$chronicle/api/correlations/$correlation/replay")"
printf '%s' "$replay" | grep -q '"result":"PASS"'
hash="$(printf '%s' "$replay" | sed -n 's/.*"stateHash":"\([^"]*\)".*/\1/p')"
[ -n "$hash" ]

cargo run --quiet -p fault-injector -- scenarios/duplicate-ledger-event.yml contracts/fixtures/payment-completed-v1.json | grep -q '"replayResult": "PASS"'
curl --fail --silent "$chronicle/api/verify/0" >/dev/null

event_row="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT event_id || '|' || partition FROM recorder.recorded_events WHERE correlation_id='$correlation' ORDER BY append_sequence LIMIT 1")"
event_id="${event_row%%|*}"
event_partition="${event_row##*|}"
curl --fail --silent -X POST "$chronicle/api/dev/corrupt/$event_id" >/dev/null
status="$(curl --silent -o /tmp/chronicle-verify.json -w '%{http_code}' "$chronicle/api/verify/$event_partition")"
[ "$status" = "422" ] || { echo "Hash verification did not detect controlled corruption" >&2; exit 1; }

bundle="$(docker compose exec -T postgres psql -U chroniclex -d chroniclex -Atc "SELECT json_build_object('correlationId','$correlation','events',json_agg(json_build_object('eventId',event_id::text,'eventType',event_type,'payload',canonical_payload->'payload')),'replayReport',json_build_object('result','FAIL'),'violations',json_build_array(json_build_object('code','HASH_CHAIN_BROKEN'))) FROM recorder.recorded_events WHERE correlation_id='$correlation'")"
curl --fail --silent "$copilot/diagnose" -H 'content-type: application/json' -d "$bundle" | grep -q 'evidenceEventIds'
echo "ChronicleX final flow passed: payment=$payment_id correlation=$correlation replayHash=$hash corruption=DETECTED copilot=GROUNDED"
