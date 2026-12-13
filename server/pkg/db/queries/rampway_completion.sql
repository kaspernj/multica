-- name: LockWorkspaceRampwayCompletionWriter :exec
-- Receipt and binding writers share this lock. The delete path takes it
-- exclusively before locking the workspace row so enqueue can keep its
-- existing agent-first row lock order.
SELECT pg_advisory_xact_lock_shared(hashtextextended(sqlc.arg('workspace_id')::uuid::text || ':rampway_completion', 0));

-- name: LockWorkspaceRampwayCompletionDelete :exec
SELECT pg_advisory_xact_lock(hashtextextended(sqlc.arg('workspace_id')::uuid::text || ':rampway_completion', 0));

-- name: GetRampwayCompletionWorkspace :one
SELECT id FROM workspace WHERE id = $1;

-- name: InsertRampwayCompletionBinding :execrows
INSERT INTO rampway_completion_binding (workspace_id, scope, run_id, revision, source_task_id)
VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING;

-- name: GetRampwayCompletionBinding :one
SELECT * FROM rampway_completion_binding
WHERE workspace_id = $1 AND scope = $2 AND run_id = $3;

-- name: AttachRampwayContinuationTask :exec
UPDATE rampway_completion_binding SET continuation_task_id = $4
WHERE workspace_id = $1 AND scope = $2 AND run_id = $3;

-- name: InsertRampwayCompletionReceipt :execrows
INSERT INTO rampway_completion_receipt (workspace_id, scope, event_id, run_id, revision, body)
VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING;

-- name: GetRampwayCompletionReceiptBody :one
SELECT body FROM rampway_completion_receipt
WHERE workspace_id = $1 AND scope = $2 AND event_id = $3;

-- name: FindRampwayCompletionReceipt :one
SELECT * FROM rampway_completion_receipt
WHERE workspace_id = $1 AND scope = $2 AND run_id = $3 AND revision = $4
ORDER BY received_at, event_id LIMIT 1;

-- name: DeleteRampwayCompletionReceiptsForWorkspace :exec
DELETE FROM rampway_completion_receipt WHERE workspace_id = $1;

-- name: DeleteRampwayCompletionBindingsForWorkspace :exec
DELETE FROM rampway_completion_binding WHERE workspace_id = $1;
