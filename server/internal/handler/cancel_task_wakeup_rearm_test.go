package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// TestCancelQueuedWakeupLegByUserRearsTheCard is the proof at the surface the
// incident was cancelled from: `multica issue cancel-task` and the web Stop
// button both land on this route, and stopping the only queued leg of a
// reviewer rule has to leave the card owned again on the next scheduler pass,
// with no manual `wakeup trigger`.
func TestCancelQueuedWakeupLegByUserRearsTheCard(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	issue := dbfx.Issue(t, "cancel rearm")
	agent := dbfx.Agent(t, "cancel rearm", testRuntimeID)
	dbfx.Cleanup(t, "DELETE FROM issue_wakeup_receipt WHERE wakeup_id IN(SELECT id FROM issue_wakeup WHERE issue_id=$1)", issue)
	dbfx.Cleanup(t, "DELETE FROM issue_wakeup WHERE issue_id=$1", issue)
	var runtimeID string
	dbfx.QueryRow(t, "SELECT runtime_id::text FROM agent WHERE id = $1", agent).Scan(&runtimeID)

	svc := service.IssueWakeupService{Tasks: testHandler.TaskService}
	ctx := context.Background()
	rule, err := svc.Create(ctx, parseUUID(issue), parseUUID(testUserID), pgtype.UUID{}, service.WakeupInput{
		AgentID: agent, Kind: "event", Mode: "continuous", EventTypes: []string{"task.completed"}, Instruction: "review the pass",
	})
	if err != nil {
		t.Fatal(err)
	}
	wakeupID := uuidToString(rule.ID)
	legFor := func() string {
		t.Helper()
		var id string
		if err := testPool.QueryRow(ctx, `SELECT id::text FROM agent_task_queue
			WHERE context->>'wakeup_id'=$1 AND status IN ('queued','deferred')
			ORDER BY created_at DESC LIMIT 1`, wakeupID).Scan(&id); err != nil {
			return ""
		}
		return id
	}
	pendingInputs := func() int {
		t.Helper()
		var n int
		dbfx.QueryRow(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=$1 AND processed_at IS NULL", wakeupID).Scan(&n)
		return n
	}

	// A finished run fires the rule, and one scheduler pass turns that firing
	// into the queued leg this test stops.
	work := dbfx.Task(t, agent, testutil.Cols{"issue_id": issue, "runtime_id": runtimeID,
		"status": "running", "started_at": testutil.Raw("now()")})
	dbfx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", work)
	if err := svc.TickWorkspaces(ctx, parseUUID(testWorkspaceID)); err != nil {
		t.Fatal(err)
	}
	leg := legFor()
	if leg == "" {
		t.Fatal("the firing never became a queued run")
	}
	if n := pendingInputs(); n != 0 {
		t.Fatalf("dispatch left %d inputs pending after starting the leg", n)
	}

	rec := httptest.NewRecorder()
	testHandler.CancelTaskByUser(rec, cancelTaskByUserRequest(t, testUserID, leg))
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel %d: %s", rec.Code, rec.Body.String())
	}
	if got := taskStatus(t, leg); got != "cancelled" {
		t.Fatalf("cancelled leg status = %q", got)
	}
	if n := pendingInputs(); n != 1 {
		t.Fatalf("the cancel left %d inputs on the rule, want the firing back as 1", n)
	}

	// The next pass delivers it as a run of its own: no new event, no manual
	// trigger, so the card keeps the reviewer the cancel was supposed to stop.
	if err := svc.TickWorkspaces(ctx, parseUUID(testWorkspaceID)); err != nil {
		t.Fatal(err)
	}
	replacement := legFor()
	if replacement == "" || replacement == leg {
		t.Fatalf("cancelling the only queued leg left the card with no wake run (legs: %q)", replacement)
	}
	if n := fCountLegs(t, wakeupID); n != 1 {
		t.Fatalf("queued legs after the re-arm = %d, want the one replacement", n)
	}
}

func fCountLegs(t *testing.T, wakeupID string) int {
	t.Helper()
	var n int
	dbfx.QueryRow(t, `SELECT count(*) FROM agent_task_queue WHERE context->>'wakeup_id'=$1 AND status IN ('queued','deferred')`, wakeupID).Scan(&n)
	return n
}
