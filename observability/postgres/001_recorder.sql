CREATE SCHEMA IF NOT EXISTS recorder;

CREATE TABLE recorder.recorded_events (
  append_sequence bigserial PRIMARY KEY,
  topic text NOT NULL,
  partition integer NOT NULL,
  record_offset bigint NOT NULL,
  event_id uuid NOT NULL UNIQUE,
  correlation_id uuid NOT NULL,
  causation_id uuid,
  event_type text NOT NULL,
  schema_version integer NOT NULL,
  producer text NOT NULL,
  occurred_at timestamptz NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  canonical_payload jsonb NOT NULL,
  previous_hash bytea,
  event_hash bytea NOT NULL,
  UNIQUE(topic,partition,record_offset)
);

CREATE TABLE recorder.integrity_violations (
  id bigserial PRIMARY KEY,
  event_id uuid,
  violation_type text NOT NULL,
  details text NOT NULL,
  detected_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION recorder.reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'recorded_events is append-only'; END $$;
CREATE TRIGGER recorded_events_append_only BEFORE UPDATE OR DELETE ON recorder.recorded_events
FOR EACH ROW EXECUTE FUNCTION recorder.reject_mutation();

DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='recorder_app') THEN
    CREATE ROLE recorder_app LOGIN PASSWORD 'recorder_local';
  END IF;
END $$;
GRANT USAGE ON SCHEMA recorder TO recorder_app;
GRANT SELECT,INSERT ON recorder.recorded_events,recorder.integrity_violations TO recorder_app;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA recorder TO recorder_app;
REVOKE UPDATE,DELETE,TRUNCATE ON recorder.recorded_events FROM recorder_app;

