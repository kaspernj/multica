CREATE INDEX CONCURRENTLY IF NOT EXISTS rampway_completion_run_idx ON rampway_completion_receipt (workspace_id, scope, run_id, revision, received_at, event_id);
