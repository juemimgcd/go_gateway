BEGIN;
CREATE TABLE IF NOT EXISTS gateway_schema_versions(version integer PRIMARY KEY);
ALTER TABLE llm_attempt_logs ADD COLUMN IF NOT EXISTS execution_state text;
INSERT INTO gateway_schema_versions(version) VALUES (1),(2) ON CONFLICT DO NOTHING;
COMMIT;
