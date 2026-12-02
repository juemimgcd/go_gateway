BEGIN;
CREATE TABLE IF NOT EXISTS llm_usage_logs (
  request_id text PRIMARY KEY,
  run_id text,
  alias text NOT NULL,
  model text NOT NULL,
  config_version text NOT NULL,
  outcome text NOT NULL,
  http_status integer NOT NULL,
  duration_ms bigint NOT NULL,
  created_at timestamptz NOT NULL,
  record jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS llm_usage_created_at ON llm_usage_logs(created_at);
CREATE INDEX IF NOT EXISTS llm_usage_run_id ON llm_usage_logs(run_id);
CREATE TABLE IF NOT EXISTS llm_attempt_logs (
  request_id text NOT NULL REFERENCES llm_usage_logs(request_id),
  attempt_no integer NOT NULL,
  channel text NOT NULL,
  input_tokens bigint,
  output_tokens bigint,
  cached_input_tokens bigint,
  cost numeric(20,9),
  currency text,
  usage_source text NOT NULL,
  billing_basis text NOT NULL,
  outcome text NOT NULL,
  PRIMARY KEY(request_id, attempt_no)
);
CREATE INDEX IF NOT EXISTS llm_attempt_channel ON llm_attempt_logs(channel);
COMMIT;
