package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

// STOE-3000. A queued row is a promise that an agent still owes this card a
// run. Two transitions retire that promise: the card reaching a terminal status,
// and a run of the same agent overtaking the row. Both must cancel inside the
// transition's own transaction (no sweeper, no cadence, no watchdog) and record
// why, and neither may touch a run that has already begun (MUL-4465).

type staleRunFixture struct {
	svc         *TaskService
	pool        *pgxpool.Pool
	workspaceID string
	userID      string
	agentID     string
	issueID     string
	runtimeID   string
}

func newStaleRunFixture(t *testing.T) staleRunFixture {
	t.Helper()
	pool := newResolveOriginatorPool(t)
	workspaceID, userID, agentID, issueID := seedAttributionFixture(t, pool)
	ctx := context.Background()

	var runtimeID string
	if err := pool.QueryRow(ctx, `SELECT runtime_id::text FROM agent WHERE id = $1`, agentID).Scan(&runtimeID); err != nil {
		t.Fatalf("read agent runtime: %v", err)
	}
	return staleRunFixture{
		svc:         &TaskService{Queries: db.New(pool), TxStarter: pool, Bus: events.New()},
		pool:        pool,
		workspaceID: workspaceID,
		userID:      userID,
		agentID:     agentID,
		issueID:     issueID,
		runtimeID:   runtimeID,
	}
}

// seedStaleRun inserts one task on the fixture's card. age pushes created_at
// into the past so a later run can be the "newer" one, and triggerID is the
// comment the row owes an answer to (empty means none). comment_thread_id is
// not passed: set_agent_task_comment_thread derives it from the trigger, and
// idx_one_pending_task_per_issue_agent_thread therefore allows one pending row
// per trigger thread — which is exactly why a busy card legitimately holds
// several queued rows. A row whose status means it has begun gets a started_at,
// which is what the unstarted fence looks at.
func (f staleRunFixture) seedStaleRun(t *testing.T, status string, age time.Duration, triggerID string) pgtype.UUID {
	t.Helper()
	begun := status == "running" || status == "dispatched" || status == "waiting_local_directory"
	var id pgtype.UUID
	if err := f.pool.QueryRow(context.Background(), `
		INSERT INTO agent_task_queue (
			agent_id, runtime_id, issue_id, status, priority, created_at,
			trigger_comment_id, started_at)
		VALUES ($1, $2, $3, $4, 0, now() - $5::interval,
		        NULLIF($6, '')::uuid,
		        CASE WHEN $7 THEN now() - $5::interval END)
		RETURNING id`,
		f.agentID, f.runtimeID, f.issueID, status, age.String(), triggerID, begun).Scan(&id); err != nil {
		t.Fatalf("seed %s run: %v", status, err)
	}
	t.Cleanup(func() { f.pool.Exec(context.Background(), `DELETE FROM agent_task_queue WHERE id = $1`, id) })
	return id
}

// seedWakeupRun inserts the shape a run enqueued by an issue wakeup actually
// has: queued, no trigger comment at all, its instruction in handoff_note, and
// the rule it came from in context. The issue_wakeup row is seeded too — enabled
// and at the revision the task carries — because that is what makes the row live
// work rather than a leftover, and ClaimAgentTask reads exactly that pair as its
// claim fence for a wake.
func (f staleRunFixture) seedWakeupRun(t *testing.T, age time.Duration, instruction string) pgtype.UUID {
	t.Helper()
	ctx := context.Background()
	wakeupID := dbid.NewV7()
	if _, err := f.pool.Exec(ctx, `
		INSERT INTO issue_wakeup (id, workspace_id, issue_id, agent_id, created_by, instruction, kind, mode)
		VALUES ($1, $2, $3, $4, $5, $6, 'event', 'continuous')`,
		wakeupID, f.workspaceID, f.issueID, f.agentID, f.userID, instruction); err != nil {
		t.Fatalf("seed wakeup rule: %v", err)
	}
	t.Cleanup(func() { f.pool.Exec(context.Background(), `DELETE FROM issue_wakeup WHERE id = $1`, wakeupID) })

	var id pgtype.UUID
	if err := f.pool.QueryRow(ctx, `
		INSERT INTO agent_task_queue (
			agent_id, runtime_id, issue_id, status, priority, created_at,
			handoff_note, trigger_summary, trigger_evidence_kind, trigger_evidence_ref_id, context)
		VALUES ($1, $2, $3, 'queued', 0, now() - $4::interval,
		        $5, 'Wakeup: ' || $5, 'issue_wakeup', $6,
		        jsonb_build_object('wakeup_id', ($6::uuid)::text, 'wakeup_revision', 1))
		RETURNING id`,
		f.agentID, f.runtimeID, f.issueID, age.String(), instruction, wakeupID).Scan(&id); err != nil {
		t.Fatalf("seed wakeup run: %v", err)
	}
	t.Cleanup(func() { f.pool.Exec(context.Background(), `DELETE FROM agent_task_queue WHERE id = $1`, id) })
	return id
}

func (f staleRunFixture) seedComment(t *testing.T, content string) pgtype.UUID {
	t.Helper()
	var id pgtype.UUID
	if err := f.pool.QueryRow(context.Background(), `
		INSERT INTO comment (issue_id, workspace_id, author_type, author_id, content)
		VALUES ($1, $2, 'member', $3, $4)
		RETURNING id`, f.issueID, f.workspaceID, f.userID, content).Scan(&id); err != nil {
		t.Fatalf("seed comment: %v", err)
	}
	return id
}

func staleTaskStatusInTx(t *testing.T, tx pgx.Tx, id pgtype.UUID) string {
	t.Helper()
	var status string
	if err := tx.QueryRow(context.Background(),
		`SELECT status FROM agent_task_queue WHERE id = $1`, id).Scan(&status); err != nil {
		t.Fatalf("read task status in transaction: %v", err)
	}
	return status
}

type cancelledRunEvidence struct {
	status      string
	errorText   string
	reason      string
	cancelledBy string
	hasEnd      bool
	context     map[string]any
}

func (f staleRunFixture) readCancelledEvidence(t *testing.T, id pgtype.UUID) cancelledRunEvidence {
	t.Helper()
	var out cancelledRunEvidence
	var reason, cancelledBy pgtype.Text
	var ctxJSON []byte
	err := f.pool.QueryRow(context.Background(), `
		SELECT status, COALESCE(error, ''), failure_reason, cancelled_by_type,
		       completed_at IS NOT NULL, COALESCE(context, '{}'::jsonb)::text
		FROM agent_task_queue WHERE id = $1`, id).
		Scan(&out.status, &out.errorText, &reason, &cancelledBy, &out.hasEnd, &ctxJSON)
	if err != nil {
		t.Fatalf("read cancelled row: %v", err)
	}
	out.reason, out.cancelledBy = reason.String, cancelledBy.String
	if err := json.Unmarshal(ctxJSON, &out.context); err != nil {
		t.Fatalf("decode task context: %v", err)
	}
	return out
}

// requireSupersedeStamp checks the recorded cancel evidence on a row the close
// retired, so "cancelled" can never mean "erased with no explanation".
func requireCloseEvidence(t *testing.T, ev cancelledRunEvidence, terminal string) {
	t.Helper()
	if ev.status != "cancelled" {
		t.Fatalf("committed status = %q, want cancelled", ev.status)
	}
	if ev.reason != "issue_closed" {
		t.Fatalf("failure_reason = %q, want issue_closed", ev.reason)
	}
	if ev.cancelledBy != "system" {
		t.Fatalf("cancelled_by_type = %q, want system", ev.cancelledBy)
	}
	if !ev.hasEnd {
		t.Fatal("a cancelled run must carry completed_at")
	}
	stamp, ok := ev.context["stale_queued_cancel"].(map[string]any)
	if !ok {
		t.Fatalf("context has no stale_queued_cancel stamp: %v", ev.context)
	}
	if stamp["reason"] != "issue_closed" || stamp["issue_status"] != terminal {
		t.Fatalf("cancel evidence = %v, want reason issue_closed and issue_status %s", stamp, terminal)
	}
}

// TestTerminalIssueStatusCancelsQueuedRunsInItsOwnTransaction is acceptance
// criterion 2: the close and the cleanup commit together. The rows are asserted
// while the status transaction is still open, which a post-commit side effect
// could not satisfy.
func TestTerminalIssueStatusCancelsQueuedRunsInItsOwnTransaction(t *testing.T) {
	for _, terminal := range []string{"done", "cancelled"} {
		t.Run(terminal, func(t *testing.T) {
			f := newStaleRunFixture(t)
			ctx := context.Background()

			// One row per shape the close has to reach: a promise with no comment
			// input at all, a comment thread still owed an answer, a scheduled
			// escalation, and two runs that already began.
			plain := f.seedStaleRun(t, "queued", 3*time.Hour, "")
			commented := f.seedStaleRun(t, "queued", 2*time.Hour, util.UUIDToString(f.seedComment(t, "answer me")))
			deferred := f.seedStaleRun(t, "deferred", 1*time.Hour, "")
			running := f.seedStaleRun(t, "running", 30*time.Minute, "")
			dispatched := f.seedStaleRun(t, "dispatched", 30*time.Minute, util.UUIDToString(f.seedComment(t, "already handed to a daemon")))

			tx, err := f.pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer tx.Rollback(ctx)
			qtx := db.New(tx)

			if _, err := tx.Exec(ctx, `UPDATE issue SET status = $2 WHERE id = $1`, f.issueID, terminal); err != nil {
				t.Fatalf("write terminal status: %v", err)
			}
			issue, err := qtx.GetIssue(ctx, util.MustParseUUID(f.issueID))
			if err != nil {
				t.Fatalf("reload issue: %v", err)
			}
			stopped, err := StopClosedIssueWakeups(ctx, qtx, issue)
			if err != nil {
				t.Fatalf("StopClosedIssueWakeups: %v", err)
			}
			if len(stopped) != 3 {
				t.Fatalf("StopClosedIssueWakeups returned %d rows, want the 3 unstarted runs", len(stopped))
			}

			// Inside the still-open transaction: the cancel is part of this write.
			for _, id := range []pgtype.UUID{plain, commented, deferred} {
				if got := staleTaskStatusInTx(t, tx, id); got != "cancelled" {
					t.Fatalf("unstarted run still %q inside the close transaction, want cancelled", got)
				}
			}
			// MUL-4465: closing a card is not permission to interrupt a pass.
			if got := staleTaskStatusInTx(t, tx, running); got != "running" {
				t.Fatalf("close cancelled a running task: %q", got)
			}
			if got := staleTaskStatusInTx(t, tx, dispatched); got != "dispatched" {
				t.Fatalf("close cancelled a dispatched task: %q", got)
			}

			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit: %v", err)
			}

			// Committed, and recorded — never a silent delete.
			for _, id := range []pgtype.UUID{plain, commented, deferred} {
				requireCloseEvidence(t, f.readCancelledEvidence(t, id), terminal)
			}
			if got := taskStatus(t, f.pool, running); got != "running" {
				t.Fatalf("running task after commit = %q, want untouched", got)
			}

			// The card owns no unstarted work any more.
			var left int
			if err := f.pool.QueryRow(ctx, `
				SELECT count(*) FROM agent_task_queue
				WHERE issue_id = $1 AND status IN ('queued','deferred') AND started_at IS NULL`,
				f.issueID).Scan(&left); err != nil {
				t.Fatalf("count remaining unstarted runs: %v", err)
			}
			if left != 0 {
				t.Fatalf("%d unstarted runs still queued on a %s card", left, terminal)
			}
		})
	}
}

// TestTerminalStatusRollbackLeavesQueuedRunsIntact proves the cancel is not a
// separate write that could outlive a failed close: roll the status transaction
// back and every row keeps its queue slot.
func TestTerminalStatusRollbackLeavesQueuedRunsIntact(t *testing.T) {
	f := newStaleRunFixture(t)
	ctx := context.Background()
	queued := f.seedStaleRun(t, "queued", 2*time.Hour, "")

	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	qtx := db.New(tx)
	if _, err := tx.Exec(ctx, `UPDATE issue SET status = 'done' WHERE id = $1`, f.issueID); err != nil {
		t.Fatalf("write terminal status: %v", err)
	}
	issue, err := qtx.GetIssue(ctx, util.MustParseUUID(f.issueID))
	if err != nil {
		t.Fatalf("reload issue: %v", err)
	}
	if _, err := StopClosedIssueWakeups(ctx, qtx, issue); err != nil {
		t.Fatalf("StopClosedIssueWakeups: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if got := taskStatus(t, f.pool, queued); got != "queued" {
		t.Fatalf("a rolled-back close left the run %q; the cancel must share the transaction", got)
	}
}

// TestCompletionCancelsOnlyRunsTheNewerPassAlreadyCovers is acceptance
// criterion 1 plus the fence that keeps it honest. Three queued rows sit on a
// card whose newer run now completes: the row with no comment input and the row
// whose trigger that run actually received are superseded, while the row whose
// comment never reached the run keeps its slot — cancelling it would drop a
// member instruction that nothing else replays, because
// reconcileCommentsOnCompletion only covers comments created after the
// completing run.
func TestCompletionCancelsOnlyRunsTheNewerPassAlreadyCovers(t *testing.T) {
	f := newStaleRunFixture(t)
	ctx := context.Background()

	undelivered := f.seedComment(t, "a thread the finished run never saw")
	delivered := f.seedComment(t, "a thread the finished run answered")

	// The completing run has to be the newest row, so the queued ones age back.
	plain := f.seedStaleRun(t, "queued", 3*time.Hour, "")
	covered := f.seedStaleRun(t, "queued", 2*time.Hour, util.UUIDToString(delivered))
	owed := f.seedStaleRun(t, "queued", 2*time.Hour, util.UUIDToString(undelivered))
	dispatched := f.seedStaleRun(t, "dispatched", 2*time.Hour, util.UUIDToString(f.seedComment(t, "handed to a daemon, never started")))
	deferred := f.seedStaleRun(t, "deferred", 2*time.Hour, "")
	runner := f.seedStaleRun(t, "running", 1*time.Hour, "")

	if _, err := f.pool.Exec(ctx, `
		UPDATE agent_task_queue SET delivered_comment_ids = ARRAY[$2::uuid] WHERE id = $1`,
		runner, delivered); err != nil {
		t.Fatalf("stamp delivered receipt: %v", err)
	}

	if _, err := f.svc.CompleteTask(ctx, runner, []byte("{}"), "", "", "", false, "", ""); err != nil {
		t.Fatalf("CompleteTask: %v", err)
	}

	if got := taskStatus(t, f.pool, runner); got != "completed" {
		t.Fatalf("completing run status = %q, want completed", got)
	}
	supersededRows := map[string]pgtype.UUID{"row with no comment input": plain, "row the run already delivered": covered}
	for name, id := range supersededRows {
		ev := f.readCancelledEvidence(t, id)
		if ev.status != "cancelled" {
			t.Fatalf("%s: status = %q, want cancelled", name, ev.status)
		}
		if ev.reason != "superseded_by_newer_run" {
			t.Fatalf("%s: failure_reason = %q, want superseded_by_newer_run", name, ev.reason)
		}
		if ev.cancelledBy != "system" || !ev.hasEnd {
			t.Fatalf("%s: cancel not recorded (cancelled_by_type=%q completed_at=%v)", name, ev.cancelledBy, ev.hasEnd)
		}
		stamp, ok := ev.context["stale_queued_cancel"].(map[string]any)
		if !ok || stamp["reason"] != "superseded_by_newer_run" {
			t.Fatalf("%s: no supersede stamp in context: %v", name, ev.context)
		}
		if stamp["superseded_by_task_id"] != util.UUIDToString(runner) {
			t.Fatalf("%s: stamp names %v, want the completing run %s", name, stamp["superseded_by_task_id"], util.UUIDToString(runner))
		}
	}
	for _, keep := range []struct {
		name string
		id   pgtype.UUID
		want string
	}{
		{"row whose comment went undelivered", owed, "queued"},
		{"dispatched row", dispatched, "dispatched"},
		{"deferred row", deferred, "deferred"},
	} {
		if got := taskStatus(t, f.pool, keep.id); got != keep.want {
			t.Fatalf("%s: status = %q, want %q", keep.name, got, keep.want)
		}
	}
}

// TestOpenCardKeepsEveryQueuedRun is the other half of MUL-4465: nothing here
// may cancel anything while the card is still open and no run has overtaken it.
func TestOpenCardKeepsEveryQueuedRun(t *testing.T) {
	f := newStaleRunFixture(t)
	ctx := context.Background()
	issue, err := db.New(f.pool).GetIssue(ctx, util.MustParseUUID(f.issueID))
	if err != nil {
		t.Fatalf("load issue: %v", err)
	}
	queued := f.seedStaleRun(t, "queued", 3*time.Hour, "")
	stopped, err := StopClosedIssueWakeups(ctx, db.New(f.pool), issue)
	if err != nil {
		t.Fatalf("StopClosedIssueWakeups: %v", err)
	}
	if len(stopped) != 0 {
		t.Fatalf("an open card cancelled %d runs", len(stopped))
	}
	if got := taskStatus(t, f.pool, queued); got != "queued" {
		t.Fatalf("open card queued run became %q", got)
	}
}

// TestCompletionNeverSupersedesAnUndeliveredWakeupRun is the STOE-3008 fence. A
// run enqueued by an issue wakeup carries its obligation in handoff_note and
// context, not in a comment id: a comment.created mirror rule filtered on an
// agent has no parent comment, so the row holds trigger_comment_id NULL and an
// empty delivered_comment_ids. Both arms of the coverage fence then hold
// vacuously and the older wake is cancelled purely because a newer run of the
// same agent finished — while nothing has ever read its instruction, because
// reconcileCommentsOnCompletion replays only comments created after the
// completing run was created. The wake keeps its slot, and the plain queued row
// the newer pass genuinely covers is still superseded: the fence is narrowed,
// not removed.
func TestCompletionNeverSupersedesAnUndeliveredWakeupRun(t *testing.T) {
	f := newStaleRunFixture(t)
	ctx := context.Background()

	delivered := f.seedComment(t, "a thread the finished run answered")

	// The measured STOE-2692 shape: the mirror wake (15:06:56Z) predates the
	// repair run (15:29:56Z), so the completing run's replay window cannot reach
	// the wake's instruction no matter which comment that run delivered.
	wake := f.seedWakeupRun(t, 3*time.Hour, "Conny Text commented on this card since your last run; read the thread and repair it.")
	covered := f.seedStaleRun(t, "queued", 2*time.Hour, util.UUIDToString(delivered))
	runner := f.seedStaleRun(t, "running", 1*time.Hour, util.UUIDToString(delivered))

	if _, err := f.pool.Exec(ctx, `
		UPDATE agent_task_queue SET delivered_comment_ids = ARRAY[$2::uuid] WHERE id = $1`,
		runner, delivered); err != nil {
		t.Fatalf("stamp delivered receipt: %v", err)
	}

	if _, err := f.svc.CompleteTask(ctx, runner, []byte("{}"), "", "", "", false, "", ""); err != nil {
		t.Fatalf("CompleteTask: %v", err)
	}

	if got := taskStatus(t, f.pool, wake); got != "queued" {
		t.Fatalf("wakeup-backed queued run became %q; a wake whose instruction never reached an agent must outlive a newer sibling run", got)
	}
	var failureReason, errorText pgtype.Text
	if err := f.pool.QueryRow(ctx, `SELECT failure_reason, error FROM agent_task_queue WHERE id = $1`, wake).Scan(&failureReason, &errorText); err != nil {
		t.Fatalf("read surviving wake: %v", err)
	}
	if failureReason.Valid || errorText.Valid {
		t.Fatalf("surviving wake carries failure_reason=%q error=%q; a live run must hold no cancel record", failureReason.String, errorText.String)
	}

	if ev := f.readCancelledEvidence(t, covered); ev.reason != "superseded_by_newer_run" {
		t.Fatalf("row the newer pass already delivered: failure_reason = %q, want superseded_by_newer_run", ev.reason)
	}

	// The surviving wake is not a leftover: ClaimAgentTask's own wakeup fence is
	// what decides whether a wake is stale, and this one is still claimable work.
	claimed, err := db.New(f.pool).ClaimAgentTask(ctx, db.ClaimAgentTaskParams{
		PrepareLeaseSecs: 60,
		AgentID:          util.MustParseUUID(f.agentID),
		RuntimeID:        util.MustParseUUID(f.runtimeID),
		RuntimeStaleSecs: 30,
	})
	if err != nil {
		t.Fatalf("claim the surviving wake: %v", err)
	}
	if util.UUIDToString(claimed.ID) != util.UUIDToString(wake) {
		t.Fatalf("claimed run %s, want the surviving wake %s", util.UUIDToString(claimed.ID), util.UUIDToString(wake))
	}
}
