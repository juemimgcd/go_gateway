BEGIN;
ALTER TABLE llm_usage_logs ADD COLUMN IF NOT EXISTS application_id text NOT NULL DEFAULT 'legacy_unattributed';
ALTER TABLE llm_usage_logs ADD COLUMN IF NOT EXISTS key_id text;
ALTER TABLE llm_usage_logs ADD COLUMN IF NOT EXISTS protocol text;
CREATE INDEX IF NOT EXISTS llm_usage_application_created ON llm_usage_logs(application_id,created_at);
CREATE INDEX IF NOT EXISTS llm_usage_application_run ON llm_usage_logs(application_id,run_id);
ALTER TABLE llm_attempt_logs ADD COLUMN IF NOT EXISTS details jsonb;
INSERT INTO gateway_schema_versions(version) VALUES (3) ON CONFLICT DO NOTHING;
COMMIT;
