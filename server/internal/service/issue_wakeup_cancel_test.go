package service

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
)

// wakeLeg returns the queued run a rule started, which is what a caller cancels.
func wakeLeg(t *testing.T, f principalFixture, id pgtype.UUID) string {
	t.Helper()
	var leg string
	f.QueryRow(t, "SELECT id FROM agent_task_queue WHERE context->>'wakeup_id'=$1 AND status='queued'", util.UUIDToString(id)).Scan(&leg)
	return leg
}

// wakeInputs counts the rule's unprocessed inputs.
func wakeInputs(t *testing.T, f principalFixture, id pgtype.UUID) int {
	t.Helper()
	return f.Count(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=$1 AND processed_at IS NULL", util.UUIDToString(id))
}

// wakeQueuedLegs counts the runs of this rule that still have to start.
func wakeQueuedLegs(t *testing.T, f principalFixture, id pgtype.UUID) int {
	t.Helper()
	return f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE context->>'wakeup_id'=$1 AND status IN ('queued','deferred')", util.UUIDToString(id))
}

// wakeReviewer stands up the continuation-review shape: a continuous event rule
// that wakes the reviewer when a run on the card ends, one finished run that
// fires it, and the queued leg the dispatch started.
func wakeReviewer(t *testing.T, f principalFixture, s *IssueWakeupService, issue pgtype.UUID, agent string) pgtype.UUID {
	t.Helper()
	w := wakeCreate(t, f, s, issue, WakeupInput{AgentID: agent, Kind: "event", Mode: "continuous",
		EventTypes: []string{"task.completed"}, Instruction: "Review the finished pass"})
	work := f.Task(t, agent, testutil.Cols{"issue_id": issue, "status": "running", "started_at": testutil.Raw("now()"),
		"runtime_id": testutil.Raw("(SELECT runtime_id FROM agent WHERE id='" + agent + "')")})
	f.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", work)
	if n := wakeInputs(t, f, w.ID); n != 1 {
		t.Fatalf("captured inputs = %d, want 1", n)
	}
	wakeTick(t, f, s, w.ID)
	if n := wakeQueuedLegs(t, f, w.ID); n != 1 {
		t.Fatalf("queued legs = %d, want 1", n)
	}
	return w.ID
}

// Cancelling a queued wake used to be terminal and silent. The firing was
// consumed when the leg was created, so nothing revisited it: a card whose only
// wake leg was cancelled lost its review with no event left to recover it, and
// every such card needed a manual `wakeup trigger`. Cancelling a leg that never
// reached a daemon now returns its inputs to the rule, which delivers them on its
// next pass under the rule's own guards.
func TestCancellingTheOnlyQueuedWakeupRunRearsTheCard(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	ctx := context.Background()
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(ctx, parseTestUUID(t, leg), actor); err != nil {
		t.Fatal(err)
	}
	// The cancelled row stays cancelled: this is the rule getting its input back,
	// not the run being requeued.
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='cancelled'", leg); n != 1 {
		t.Fatalf("leg %s did not stay cancelled", leg)
	}
	if n := wakeInputs(t, f, id); n != 1 {
		t.Fatalf("pending inputs after the cancel = %d, want the firing back as 1", n)
	}

	// The next scheduler pass delivers it as a run of its own, with no manual
	// trigger and no new event, so the card keeps its wake.
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 1 {
		t.Fatalf("queued legs after the pass = %d, want the one re-armed leg", n)
	}
	if n := wakeRuns(t, f, id); n != 2 {
		t.Fatalf("runs of this rule = %d, want the cancelled one and its replacement", n)
	}
	if n := wakeInputs(t, f, id); n != 0 {
		t.Fatalf("the re-armed leg left %d inputs pending", n)
	}

	// Cancelling the replacement re-arms again, which is what makes the card
	// un-orphanable rather than lucky once.
	if _, err := f.svc.TaskSvc.CancelTaskByUser(ctx, parseTestUUID(t, wakeLeg(t, f, id)), actor); err != nil {
		t.Fatal(err)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 1 {
		t.Fatalf("queued legs after a second cancel = %d, want 1", n)
	}
}

// The cancellation that started the incident also cancelled legs a card still had
// waiting behind — real duplicates. Handing such a leg's input back must not
// spend a second run: the surviving queued run takes the instruction along, which
// is the platform's existing join.
func TestCancellingADuplicateWakeupRunHandsItsInputToTheSurvivor(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	survivor := wakeWaitingRun(t, f, issue, agent, f.UserID)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
		t.Fatal(err)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 0 {
		t.Fatalf("the cancelled duplicate started %d new legs, want its input kept for the waiting run", n)
	}
	if n := wakeInputs(t, f, id); n != 1 {
		t.Fatalf("waiting run left %d inputs unclaimed", n)
	}
	// Claiming the survivor delivers the review instruction, so cancelling the
	// duplicate lost nothing.
	if notes := wakeClaim(t, f, s, survivor); !strings.Contains(notes, "Review the finished pass") {
		t.Fatalf("the surviving run's prompt lacks the re-armed instruction: %q", notes)
	}
}

// A run a daemon already claimed delivered its prompt to the agent, so stopping it
// is the caller's decision and the rule must not resend it.
func TestCancellingAStartedWakeupRunLeavesTheRuleSpent(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	wakeStart(t, f, leg)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
		t.Fatal(err)
	}
	if n := wakeInputs(t, f, id); n != 0 {
		t.Fatalf("a run that started handed back %d inputs, want 0", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeRuns(t, f, id); n != 1 {
		t.Fatalf("runs of this rule = %d, want only the delivered one", n)
	}
}

// Turning a rule off is how a card's wake is genuinely ended: Disable withdraws the
// rule's unstarted runs and drops its inputs. Neither a bulk withdrawal nor a later
// cancel of that leg may put the input back, or disabling would stop nothing.
func TestCancellingALegOfADisabledRuleStartsNoRun(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)

	if _, err := s.Disable(context.Background(), issue, id, parseTestUUID(t, f.UserID)); err != nil {
		t.Fatal(err)
	}
	if n := wakeQueuedLegs(t, f, id); n != 0 {
		t.Fatalf("disabling the rule left %d legs queued", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeRuns(t, f, id); n != 1 {
		t.Fatalf("runs of the disabled rule = %d, want only the leg it withdrew (last was %s)", n, leg)
	}
}

// A workflow hand-off withdraws the previous handler's promise because the card
// moved on with it. That stop stays terminal: re-arming here would wake an agent
// that no longer owns the issue.
func TestHandoffCancelKeepsTheWakeupSpent(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)

	if _, err := f.svc.TaskSvc.CancelTaskForHandoff(context.Background(), parseTestUUID(t, leg),
		TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}); err != nil {
		t.Fatal(err)
	}
	if n := wakeInputs(t, f, id); n != 0 {
		t.Fatalf("a hand-off put %d inputs back on the rule, want 0", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeRuns(t, f, id); n != 1 {
		t.Fatalf("runs of this rule = %d, want only the hand-off's cancelled one", n)
	}
}

// The re-arm is not mode-specific: a one-time rule gets its input back too. What
// differs is what the rule does with it, because starting a run already is a
// one-time rule's single delivery, so its own once guard drops the returned input
// instead of spending a second run. That is the boundary documented in
// apps/docs/content/docs/issue-wakeups.mdx (#cancel-a-wake-run).
func TestCancellingALegOfAOnceRuleLeavesTheSpentRuleAlone(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	rule := wakeCreate(t, f, s, issue, WakeupInput{AgentID: agent, Kind: "event", Mode: "once",
		EventTypes: []string{"task.completed"}, Instruction: "review the pass"})
	work := f.Task(t, agent, testutil.Cols{"issue_id": issue, "status": "running", "started_at": testutil.Raw("now()"),
		"runtime_id": testutil.Raw("(SELECT runtime_id FROM agent WHERE id='" + agent + "')")})
	f.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", work)
	wakeTick(t, f, s, rule.ID)
	leg := wakeLeg(t, f, rule.ID)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg),
		TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}); err != nil {
		t.Fatal(err)
	}
	if n := wakeInputs(t, f, rule.ID); n != 1 {
		t.Fatalf("pending inputs after the cancel = %d, want the firing back as 1", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, rule.ID); n != 0 {
		t.Fatalf("the spent one-time rule started %d further legs, want 0", n)
	}
	if n := wakeRuns(t, f, rule.ID); n != 1 {
		t.Fatalf("runs of this rule = %d, want the one delivery it is allowed", n)
	}
}
