package service

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/taskfailure"
)

// fleetAdmissionRefusalWitness is the local Fleet admission no-capacity refusal
// (llama-cluster ADMISSION_NO_CAPACITY_MESSAGE). These tests drive the real
// FailTask persistence path for STOE-1760: the refusal must produce exactly one
// bounded retry child, and nothing else may start retrying capacity failures.
const fleetAdmissionRefusalWitness = "local Fleet admission has no capacity available for a new session binding; retry later"

// fleetAdmissionFixture seeds the agent/runtime/issue graph and returns the ids
// a retry test needs.
func fleetAdmissionFixture(t *testing.T) (pool *pgxpool.Pool, agentID, runtimeID, issueID string) {
	t.Helper()
	pool = newResolveOriginatorPool(t)
	ctx := context.Background()
	_, _, agentID, issueID = seedAttributionFixture(t, pool)
	// agent_task_queue.runtime_id is NOT NULL; reuse the fixture agent's runtime.
	if err := pool.QueryRow(ctx, `SELECT runtime_id::text FROM agent WHERE id = $1`, agentID).Scan(&runtimeID); err != nil {
		t.Fatalf("read agent runtime: %v", err)
	}
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM agent_task_queue WHERE issue_id = $1`, issueID)
	})
	return pool, agentID, runtimeID, issueID
}

// insertRunningIssueTask inserts a running issue-linked task with the given
// attempt budget and returns its id.
func insertRunningIssueTask(t *testing.T, pool *pgxpool.Pool, agentID, runtimeID, issueID string, attempt, maxAttempts int) pgtype.UUID {
	t.Helper()
	var id pgtype.UUID
	if err := pool.QueryRow(context.Background(), `
		INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, priority, attempt, max_attempts, session_id, work_dir)
		VALUES ($1, $2, $3, 'running', 0, $4, $5, 'src-session', '/tmp/src-workdir')
		RETURNING id
	`, agentID, runtimeID, issueID, attempt, maxAttempts).Scan(&id); err != nil {
		t.Fatalf("insert running task: %v", err)
	}
	return id
}

func countRetryChildren(t *testing.T, pool *pgxpool.Pool, parentID pgtype.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM agent_task_queue WHERE parent_task_id = $1`, parentID).Scan(&n); err != nil {
		t.Fatalf("count retry children: %v", err)
	}
	return n
}

// TestFailTaskFleetAdmissionRefusalCreatesSingleRetryChild is the happy path: a
// task that fails with the Fleet admission refusal and NO explicit reason must
// be classified to the dedicated reason and produce exactly one bounded retry
// child that inherits the owner, the card and the attempt budget.
func TestFailTaskFleetAdmissionRefusalCreatesSingleRetryChild(t *testing.T) {
	pool, agentID, runtimeID, issueID := fleetAdmissionFixture(t)
	ctx := context.Background()
	q := db.New(pool)
	parentID := insertRunningIssueTask(t, pool, agentID, runtimeID, issueID, 1, 2)

	svc := NewTaskService(q, pool, nil, events.New())
	if _, err := svc.FailTask(ctx, parentID, fleetAdmissionRefusalWitness, "", "", "", "", false, "", ""); err != nil {
		t.Fatalf("FailTask: %v", err)
	}

	// The parent is terminal and carries the dedicated reason.
	var parentStatus, parentReason string
	if err := pool.QueryRow(ctx, `SELECT status, failure_reason FROM agent_task_queue WHERE id = $1`, parentID).
		Scan(&parentStatus, &parentReason); err != nil {
		t.Fatalf("read parent: %v", err)
	}
	if parentStatus != "failed" {
		t.Errorf("parent status = %q, want failed", parentStatus)
	}
	if parentReason != taskfailure.ReasonFleetAdmissionNoCapacity.String() {
		t.Errorf("parent failure_reason = %q, want %q", parentReason, taskfailure.ReasonFleetAdmissionNoCapacity)
	}

	// Exactly one retry child — the deduplication contract.
	if got := countRetryChildren(t, pool, parentID); got != 1 {
		t.Fatalf("retry children = %d, want exactly 1", got)
	}
	var childStatus string
	var childAgent, childIssue pgtype.UUID
	var childAttempt, childMaxAttempts int32
	if err := pool.QueryRow(ctx, `
		SELECT status, agent_id, issue_id, attempt, max_attempts
		FROM agent_task_queue WHERE parent_task_id = $1
	`, parentID).Scan(&childStatus, &childAgent, &childIssue, &childAttempt, &childMaxAttempts); err != nil {
		t.Fatalf("read retry child: %v", err)
	}
	// The dedicated reason retries immediately (no bespoke schedule), so the
	// child is queued and claimable at once.
	if childStatus != "queued" {
		t.Errorf("child status = %q, want queued", childStatus)
	}
	// Bounded by the EXISTING attempts: the ceiling is not widened, so the child
	// keeps the parent's max_attempts and the next attempt number.
	if childAttempt != 2 {
		t.Errorf("child attempt = %d, want 2 (parent attempt 1 + 1)", childAttempt)
	}
	if childMaxAttempts != 2 {
		t.Errorf("child max_attempts = %d, want 2 (existing ceiling, not widened)", childMaxAttempts)
	}
	// Original card and owner are preserved so the retry is the owner's next
	// attempt on the same issue (later owner work continues).
	if util.UUIDToString(childAgent) != agentID {
		t.Errorf("child agent = %s, want the owner agent %s", util.UUIDToString(childAgent), agentID)
	}
	if util.UUIDToString(childIssue) != issueID {
		t.Errorf("child issue = %s, want the card %s", util.UUIDToString(childIssue), issueID)
	}
}

// TestFailTaskFleetAdmissionMixedVersionDaemonRetries covers the un-upgraded
// daemon: it reports agent_error.provider_capacity_or_rate_limit for the refusal
// (its classifier matches the bare phrase), and the server's witness-based
// normalization must still produce the bounded retry.
func TestFailTaskFleetAdmissionMixedVersionDaemonRetries(t *testing.T) {
	pool, agentID, runtimeID, issueID := fleetAdmissionFixture(t)
	ctx := context.Background()
	q := db.New(pool)
	parentID := insertRunningIssueTask(t, pool, agentID, runtimeID, issueID, 1, 2)

	svc := NewTaskService(q, pool, nil, events.New())
	if _, err := svc.FailTask(ctx, parentID, fleetAdmissionRefusalWitness, "", "", "",
		taskfailure.ReasonAgentProviderCapacityOrRateLimit.String(), false, "", ""); err != nil {
		t.Fatalf("FailTask: %v", err)
	}

	var parentReason string
	if err := pool.QueryRow(ctx, `SELECT failure_reason FROM agent_task_queue WHERE id = $1`, parentID).
		Scan(&parentReason); err != nil {
		t.Fatalf("read parent: %v", err)
	}
	if parentReason != taskfailure.ReasonFleetAdmissionNoCapacity.String() {
		t.Errorf("parent failure_reason = %q, want the upgraded %q", parentReason, taskfailure.ReasonFleetAdmissionNoCapacity)
	}
	if got := countRetryChildren(t, pool, parentID); got != 1 {
		t.Fatalf("retry children = %d, want exactly 1 (mixed-version daemon must still retry)", got)
	}
}

// TestFailTaskFleetAdmissionRespectsAttemptCeiling proves the retry is bounded by
// the existing attempt budget: once the child's attempt reaches max_attempts, a
// repeated failure produces no further child.
func TestFailTaskFleetAdmissionRespectsAttemptCeiling(t *testing.T) {
	pool, agentID, runtimeID, issueID := fleetAdmissionFixture(t)
	ctx := context.Background()
	q := db.New(pool)
	svc := NewTaskService(q, pool, nil, events.New())

	// First failure at attempt 1 → one child at attempt 2.
	parentID := insertRunningIssueTask(t, pool, agentID, runtimeID, issueID, 1, 2)
	if _, err := svc.FailTask(ctx, parentID, fleetAdmissionRefusalWitness, "", "", "", "", false, "", ""); err != nil {
		t.Fatalf("FailTask parent: %v", err)
	}
	if got := countRetryChildren(t, pool, parentID); got != 1 {
		t.Fatalf("retry children after first failure = %d, want 1", got)
	}
	var childID pgtype.UUID
	if err := pool.QueryRow(ctx, `SELECT id FROM agent_task_queue WHERE parent_task_id = $1`, parentID).
		Scan(&childID); err != nil {
		t.Fatalf("read retry child: %v", err)
	}

	// The child exhausts its budget (attempt 2 == max_attempts 2) and fails with
	// the same refusal: the ceiling must stop a grandchild.
	if _, err := pool.Exec(ctx, `UPDATE agent_task_queue SET status = 'running' WHERE id = $1`, childID); err != nil {
		t.Fatalf("mark child running: %v", err)
	}
	if _, err := svc.FailTask(ctx, childID, fleetAdmissionRefusalWitness, "", "", "", "", false, "", ""); err != nil {
		t.Fatalf("FailTask child: %v", err)
	}
	if got := countRetryChildren(t, pool, childID); got != 0 {
		t.Fatalf("grandchildren after ceiling = %d, want 0", got)
	}
}

// TestFailTaskFleetAdmissionRefusalControls proves the fix is NARROW: no other
// capacity-shaped or overflow failure starts retrying. A genuine provider rate
// limit and a genuine context overflow must both stay terminal.
func TestFailTaskFleetAdmissionRefusalControls(t *testing.T) {
	cases := []struct {
		name          string
		errMsg        string
		failureReason string
	}{
		{
			// Genuine provider rate limiting: the broad capacity bucket is
			// deliberately NOT on the retry allowlist.
			name:          "genuine provider rate limit",
			errMsg:        "API Error: 429 Too Many Requests",
			failureReason: taskfailure.ReasonAgentProviderCapacityOrRateLimit.String(),
		},
		{
			// A capacity phrase without the Fleet session-binding witness must
			// not be upgraded, so it stays terminal too.
			name:          "generic no capacity",
			errMsg:        "No capacity available at the provider",
			failureReason: taskfailure.ReasonAgentProviderCapacityOrRateLimit.String(),
		},
		{
			// Genuine context overflow is preserved and never retried.
			name:          "context overflow",
			errMsg:        "Error: context length exceeded for model gpt-4",
			failureReason: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool, agentID, runtimeID, issueID := fleetAdmissionFixture(t)
			ctx := context.Background()
			q := db.New(pool)
			parentID := insertRunningIssueTask(t, pool, agentID, runtimeID, issueID, 1, 2)

			svc := NewTaskService(q, pool, nil, events.New())
			if _, err := svc.FailTask(ctx, parentID, tc.errMsg, "", "", "", tc.failureReason, false, "", ""); err != nil {
				t.Fatalf("FailTask: %v", err)
			}
			if got := countRetryChildren(t, pool, parentID); got != 0 {
				t.Fatalf("retry children = %d, want 0 (this failure must not retry)", got)
			}
		})
	}
}
