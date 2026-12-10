-- name: InsertRampwayCompletionBinding :execrows
INSERT INTO rampway_completion_binding (scope, run_id, revision, source_task_id)
VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING;

-- name: GetRampwayCompletionBinding :one
SELECT * FROM rampway_completion_binding
WHERE scope = $1 AND run_id = $2;

-- name: AttachRampwayContinuationTask :exec
UPDATE rampway_completion_binding SET continuation_task_id = $3
WHERE scope = $1 AND run_id = $2;

-- name: InsertRampwayCompletionReceipt :execrows
INSERT INTO rampway_completion_receipt (scope, event_id, run_id, revision, body)
VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING;

-- name: GetRampwayCompletionReceiptBody :one
SELECT body FROM rampway_completion_receipt
WHERE scope = $1 AND event_id = $2;

-- name: FindRampwayCompletionReceipt :one
SELECT * FROM rampway_completion_receipt
WHERE scope = $1 AND run_id = $2 AND revision = $3
ORDER BY received_at, event_id LIMIT 1;
