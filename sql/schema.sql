CREATE TABLE IF NOT EXISTS orders (
  id TEXT PRIMARY KEY,
  data JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS worker_state (
  id TEXT PRIMARY KEY,
  resume_token JSONB,
  last_event_ts TIMESTAMPTZ,
  events_processed BIGINT DEFAULT 0,
  last_flush_ts TIMESTAMPTZ
);

INSERT INTO worker_state(id, resume_token, last_event_ts, events_processed, last_flush_ts)
VALUES ('cs_worker', NULL, NULL, 0, NULL)
ON CONFLICT (id) DO NOTHING;
