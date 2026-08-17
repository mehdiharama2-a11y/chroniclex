CREATE SCHEMA IF NOT EXISTS payment;

CREATE TABLE payment.payments (
  id uuid PRIMARY KEY,
  payment_reference text NOT NULL UNIQUE,
  amount numeric(19,2) NOT NULL CHECK (amount > 0),
  currency char(3) NOT NULL,
  status text NOT NULL CHECK (status IN ('PENDING','POSTED','REJECTED')),
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payment.payment_outbox (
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

CREATE TABLE payment.processed_commands (
  command_id uuid PRIMARY KEY,
  result_id uuid NOT NULL REFERENCES payment.payments(id),
  processed_at timestamptz NOT NULL DEFAULT now()
);
