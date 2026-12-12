package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Stopping a wake run happens through POST /api/tasks/{taskId}/cancel — that is
// where `multica issue cancel-task` and the web Stop button land, and it is how the
// 192 runs of the incident were cancelled. These tests run that route so the
// recovery is proven on the surface the orphaning happened, not only on the service
// underneath it.

// wakeLegFixture stands up one card's wake: a rule that fired, and the queued run
// the scheduler started from that firing, which is what the test stops.
func wakeLegFixture(t *testing.T, mode string) (issue, agent, wakeup, leg string) {
	t.Helper()
	issue = dbfx.Issue(t, "cancel rearm "+mode)
	agent = dbfx.Agent(t, "cancel rearm "+mode, testRuntimeID)
	dbfx.Cleanup(t, "DELETE FROM issue_wakeup_receipt WHERE wakeup_id IN(SELECT id FROM issue_wakeup WHERE issue_id=$1)", issue)
	dbfx.Cleanup(t, "DELETE FROM issue_wakeup WHERE issue_id=$1", issue)
	var runtimeID string
	dbfx.QueryRow(t, "SELECT runtime_id::text FROM agent WHERE id = $1", agent).Scan(&runtimeID)

	svc := service.IssueWakeupService{Tasks: testHandler.TaskService}
	ctx := context.Background()
	rule, err := svc.Create(ctx, parseUUID(issue), parseUUID(testUserID), pgtype.UUID{}, service.WakeupInput{
		AgentID: agent, Kind: "event", Mode: mode, EventTypes: []string{"task.completed"}, Instruction: "review the pass",
	})
	if err != nil {
		t.Fatal(err)
	}
	// A finished run fires the rule; one scheduler pass turns that firing into the
	// queued leg this test stops.
	work := dbfx.Task(t, agent, testutil.Cols{"issue_id": issue, "runtime_id": runtimeID,
		"status": "running", "started_at": testutil.Raw("now()")})
	dbfx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", work)
	if err := svc.TickWorkspaces(ctx, parseUUID(testWorkspaceID)); err != nil {
		t.Fatal(err)
	}
	if err := testPool.QueryRow(ctx, `SELECT id::text FROM agent_task_queue
		WHERE context->>'wakeup_id'=$1 AND status IN ('queued','deferred')
		ORDER BY created_at DESC LIMIT 1`, uuidToString(rule.ID)).Scan(&leg); err != nil {
		t.Fatalf("the firing never became a queued run: %v", err)
	}
	return issue, agent, uuidToString(rule.ID), leg
}

func wakePendingInputs(t *testing.T, wakeup string) int {
	t.Helper()
	var n int
	dbfx.QueryRow(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=$1 AND processed_at IS NULL", wakeup).Scan(&n)
	return n
}

func wakeQueuedLegs(t *testing.T, wakeup string) int {
	t.Helper()
	var n int
	dbfx.QueryRow(t, `SELECT count(*) FROM agent_task_queue WHERE context->>'wakeup_id'=$1 AND status IN ('queued','deferred')`, wakeup).Scan(&n)
	return n
}

func wakeTickNow(t *testing.T) {
	t.Helper()
	if err := (&service.IssueWakeupService{Tasks: testHandler.TaskService}).
		TickWorkspaces(context.Background(), parseUUID(testWorkspaceID)); err != nil {
		t.Fatal(err)
	}
}

// stopWakeupRun cancels one run through the route. A nil ctx keeps the request on
// the recorder's own context.
func stopWakeupRun(t *testing.T, ctx context.Context, taskID string) (int, string) {
	t.Helper()
	req := cancelTaskByUserRequest(t, testUserID, taskID)
	if ctx != nil {
		req = req.WithContext(ctx)
	}
	rec := httptest.NewRecorder()
	testHandler.CancelTaskByUser(rec, req)
	return rec.Code, rec.Body.String()
}

// TestCancelQueuedWakeupLegByUserRearsTheCard is the read-back the card asks for:
// stop the only queued leg of a continuous reviewer rule and a replacement appears
// on the next scheduler pass, with no manual trigger and no new event.
func TestCancelQueuedWakeupLegByUserRearsTheCard(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	_, _, wakeup, leg := wakeLegFixture(t, "continuous")
	if n := wakePendingInputs(t, wakeup); n != 0 {
		t.Fatalf("dispatch left %d inputs pending after starting the leg", n)
	}

	if code, body := stopWakeupRun(t, nil, leg); code != http.StatusOK {
		t.Fatalf("cancel %d: %s", code, body)
	}
	if got := taskStatus(t, leg); got != "cancelled" {
		t.Fatalf("cancelled leg status = %q", got)
	}
	if n := wakePendingInputs(t, wakeup); n != 1 {
		t.Fatalf("the cancel left %d inputs on the rule, want the firing back as 1", n)
	}

	wakeTickNow(t)
	if n := wakeQueuedLegs(t, wakeup); n != 1 {
		t.Fatalf("queued legs after the pass = %d, want the one replacement", n)
	}
	if n := wakePendingInputs(t, wakeup); n != 0 {
		t.Fatalf("the replacement left %d inputs pending", n)
	}
}

// The same through the route for a one-time rule, which is the case that stayed
// broken while the re-arm only returned inputs: a spent once rule drops anything
// that comes back to it, because starting a run already counted as its delivery.
func TestCancelQueuedOnceWakeupLegByUserRearsTheCard(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	_, _, wakeup, leg := wakeLegFixture(t, "once")

	if code, body := stopWakeupRun(t, nil, leg); code != http.StatusOK {
		t.Fatalf("cancel %d: %s", code, body)
	}
	if n := wakePendingInputs(t, wakeup); n != 1 {
		t.Fatalf("the cancel left %d inputs on the one-time rule, want the firing back", n)
	}
	var enabled bool
	var spent string
	dbfx.QueryRow(t, "SELECT enabled, COALESCE(last_task_id::text,'') FROM issue_wakeup WHERE id=$1", wakeup).Scan(&enabled, &spent)
	if !enabled || spent != "" {
		t.Fatalf("the one-time rule stayed spent by a run that never delivered: enabled=%v last_task_id=%q", enabled, spent)
	}

	wakeTickNow(t)
	if n := wakeQueuedLegs(t, wakeup); n != 1 {
		t.Fatalf("queued legs after the pass = %d, want the one-time rule's replacement", n)
	}
}

// A second queued run of the same agent on the same card is what a duplicate
// actually is. Stopping it hands its firing to the run that survives rather than
// starting another, so removing a duplicate through the API costs nothing.
func TestCancelDuplicateWakeupLegByUserHandsTheInputToTheSurvivor(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	issue, agent, wakeup, leg := wakeLegFixture(t, "continuous")
	survivor := dbfx.Task(t, agent, testutil.Cols{
		"issue_id": issue, "status": "queued", "originator_user_id": testUserID, "accountable_user_id": testUserID,
		"runtime_id": testutil.Raw("(SELECT runtime_id FROM agent WHERE id='" + agent + "')"),
	})

	if code, body := stopWakeupRun(t, nil, leg); code != http.StatusOK {
		t.Fatalf("cancel %d: %s", code, body)
	}
	wakeTickNow(t)
	if n := wakeQueuedLegs(t, wakeup); n != 0 {
		t.Fatalf("the cancelled duplicate started %d new legs, want its input kept for the survivor", n)
	}
	if n := wakePendingInputs(t, wakeup); n != 1 {
		t.Fatalf("the survivor left %d inputs unclaimed", n)
	}
	if got := taskStatus(t, survivor); got != "queued" {
		t.Fatalf("the surviving run is %s, want it still queued", got)
	}
}

// Partial failure is the state the incident left behind: a cancellation that
// committed while its recovery did not. Through the route that Stop has to fail,
// leave the run queued, and stay repairable by the caller's own retry.
func TestCancelQueuedWakeupLegFailureKeepsTheRunStoppable(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	_, _, wakeup, leg := wakeLegFixture(t, "continuous")

	guard, err := testPool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Rollback(context.Background())
	if err := guard.QueryRow(context.Background(),
		"SELECT id FROM issue_wakeup WHERE id=$1 FOR UPDATE", wakeup).Scan(new(string)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if code, _ := stopWakeupRun(t, ctx, leg); code == http.StatusOK {
		t.Fatal("the route reported a cancelled run whose wakeup was locked by someone else")
	}
	if got := taskStatus(t, leg); got != "queued" {
		t.Fatalf("the interrupted Stop left the run %s, want it rolled back to queued", got)
	}
	if n := wakePendingInputs(t, wakeup); n != 0 {
		t.Fatalf("the interrupted Stop returned %d inputs, want the whole transaction rolled back", n)
	}
	if err := guard.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}

	if code, body := stopWakeupRun(t, nil, leg); code != http.StatusOK {
		t.Fatalf("retry cancel %d: %s", code, body)
	}
	if n := wakePendingInputs(t, wakeup); n != 1 {
		t.Fatalf("the retried Stop left %d inputs, want the firing back", n)
	}
	wakeTickNow(t)
	if n := wakeQueuedLegs(t, wakeup); n != 1 {
		t.Fatalf("queued legs after the retry = %d, want the replacement", n)
	}
}

// A queued run that came from no rule has no trigger to return: direct assignment,
// a mention, a chat turn or an autopilot started it, and the card stays owned by
// that source rather than by its queue row. The route's Stop is the card's only
// wake for such a run, so it needs no re-arm — and must not invent a phantom run.
func TestCancelQueuedAssignmentRunByUserStartsNothing(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	issue := dbfx.Issue(t, "cancel plain run")
	agent := dbfx.Agent(t, "cancel plain run", testRuntimeID)
	plain := dbfx.Task(t, agent, testutil.Cols{
		"issue_id": issue, "status": "queued", "originator_user_id": testUserID, "accountable_user_id": testUserID,
		"runtime_id": testutil.Raw("(SELECT runtime_id FROM agent WHERE id='" + agent + "')"),
	})

	if code, body := stopWakeupRun(t, nil, plain); code != http.StatusOK {
		t.Fatalf("cancel %d: %s", code, body)
	}
	if got := taskStatus(t, plain); got != "cancelled" {
		t.Fatalf("the plain run is %s, want cancelled", got)
	}
	wakeTickNow(t)
	var queued int
	dbfx.QueryRow(t, `SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND status IN ('queued','deferred')`, issue).Scan(&queued)
	if queued != 0 {
		t.Fatalf("stopping a non-wakeup run invented %d queued runs on the card, want none", queued)
	}
}

// The recovery only works while the firing is still there for the Stop to hand back,
// and the scheduler's seven-day receipt prune used to run ahead of that: a wake leg
// that no daemon claimed inside the week lost its input, so this Stop committed the
// same orphan as the incident, seven days later and with no manual trigger in sight.
// The prune now keeps an input while the run that consumed it is still stoppable,
// which the route's own scheduler pass has to prove.
func TestCancelQueuedWakeupLegAfterReceiptPruningRearsTheCard(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	_, _, wakeup, leg := wakeLegFixture(t, "continuous")
	dbfx.Exec(t, "UPDATE issue_wakeup_receipt SET processed_at = now() - interval '8 days' WHERE task_id=$1", leg)

	// The ordinary pass, not a new sweeper: TickWorkspaces runs the existing cleanup.
	wakeTickNow(t)
	var kept int
	dbfx.QueryRow(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE task_id=$1", leg).Scan(&kept)
	if kept != 1 {
		t.Fatalf("the prune deleted the trigger of a run nobody ever claimed: %d row(s) left", kept)
	}

	if code, body := stopWakeupRun(t, nil, leg); code != http.StatusOK {
		t.Fatalf("cancel of an aged but stoppable leg %d: %s", code, body)
	}
	if n := wakePendingInputs(t, wakeup); n != 1 {
		t.Fatalf("the aged Stop left %d inputs on the rule, want the firing back as 1", n)
	}
	wakeTickNow(t)
	if n := wakeQueuedLegs(t, wakeup); n != 1 {
		t.Fatalf("queued legs after the pass = %d, want the replacement with no manual trigger", n)
	}
}

// Once the firing is gone there is nothing to hand back, and committing the Stop would
// be the orphan with a 200 on it. The route refuses instead and names the caller's two
// moves; waking the rule again is one of them, so the test takes it and shows the same
// Stop then succeeding while the card keeps its wake.
func TestCancelQueuedWakeupLegWithMissingTriggerIsRefusedByAPI(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	issue, _, wakeup, leg := wakeLegFixture(t, "continuous")
	dbfx.Exec(t, "DELETE FROM issue_wakeup_receipt WHERE task_id=$1", leg)

	code, body := stopWakeupRun(t, nil, leg)
	if code != http.StatusConflict {
		t.Fatalf("a Stop with no trigger left returned %d: %s", code, body)
	}
	if !strings.Contains(body, "wake_leg_unrecoverable") || !strings.Contains(body, wakeup) {
		t.Fatalf("the refusal does not carry the code and the rule it is about: %s", body)
	}
	if got := taskStatus(t, leg); got != "queued" {
		t.Fatalf("the refused Stop left the run %s, want the card still owned by a queued leg", got)
	}

	svc := service.IssueWakeupService{Tasks: testHandler.TaskService}
	if err := svc.Trigger(context.Background(), parseUUID(issue), parseUUID(wakeup), parseUUID(testUserID)); err != nil {
		t.Fatalf("the recovery the refusal names: %v", err)
	}
	if code, body := stopWakeupRun(t, nil, leg); code != http.StatusOK {
		t.Fatalf("the Stop after waking the rule again %d: %s", code, body)
	}
	if got := taskStatus(t, leg); got != "cancelled" {
		t.Fatalf("the leg is %s after the recovery Stop", got)
	}
	wakeTickNow(t)
	if n := wakeQueuedLegs(t, wakeup); n != 1 {
		t.Fatalf("queued legs after the recovery = %d, want the one replacement", n)
	}
}
