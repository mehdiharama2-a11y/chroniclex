CREATE SCHEMA IF NOT EXISTS ledger;

CREATE TABLE ledger.consumer_inbox (
  event_id uuid PRIMARY KEY,
  correlation_id uuid NOT NULL,
  event_type text NOT NULL,
  payload jsonb NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  processed_at timestamptz
);

CREATE TABLE ledger.postings (
  id uuid PRIMARY KEY,
  payment_id uuid NOT NULL UNIQUE,
  correlation_id uuid NOT NULL,
  amount numeric(19,2) NOT NULL CHECK (amount > 0),
  currency char(3) NOT NULL,
  status text NOT NULL CHECK (status IN ('POSTED','REJECTED')),
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ledger.entries (
  id bigserial PRIMARY KEY,
  posting_id uuid NOT NULL REFERENCES ledger.postings(id),
  account_code text NOT NULL,
  side text NOT NULL CHECK (side IN ('DEBIT','CREDIT')),
  amount numeric(19,2) NOT NULL CHECK (amount > 0),
  currency char(3) NOT NULL
);

CREATE TABLE ledger.ledger_outbox (
  event_id uuid PRIMARY KEY,
  correlation_id uuid NOT NULL,
  event_type text NOT NULL,
  payload jsonb NOT NULL,
  attempts integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now()
);
