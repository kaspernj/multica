package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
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

// wakeReviewer stands up the continuation-review shape a card is left with: a
// rule that wakes the reviewer when a run on the card ends, one finished run that
// fires it, and the queued leg the dispatch started.
func wakeReviewer(t *testing.T, f principalFixture, s *IssueWakeupService, issue pgtype.UUID, agent string) pgtype.UUID {
	t.Helper()
	return wakeReviewerMode(t, f, s, issue, agent, "continuous").ID
}

// wakeReviewerMode is wakeReviewer for either rule mode, because a Stop has to
// answer for both: a repeating rule that still owes deliveries, and a one-time
// rule whose only delivery was the run being stopped.
func wakeReviewerMode(t *testing.T, f principalFixture, s *IssueWakeupService, issue pgtype.UUID, agent, mode string) db.IssueWakeup {
	t.Helper()
	w := wakeCreate(t, f, s, issue, WakeupInput{AgentID: agent, Kind: "event", Mode: mode,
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
	return w
}

// Cancelling a queued wake used to be terminal and silent. The firing was
// consumed when the leg was created, so nothing revisited it: a card whose only
// queued leg was cancelled lost its review with no event left to recover it, and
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

// A one-time rule's single delivery was counted by the run that started, even when
// no daemon ever claimed it: the returned input hit the rule's own once guard and
// was dropped, so the card ended up exactly as orphaned as the incident described.
// An explicit Stop of the run that spent the rule now revives it, and the wake
// arrives.
func TestCancellingTheOnlyLegOfAOnceRuleRearsTheCard(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	rule := wakeReviewerMode(t, f, s, issue, agent, "once")
	leg := wakeLeg(t, f, rule.ID)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
		t.Fatal(err)
	}
	if n := wakeInputs(t, f, rule.ID); n != 1 {
		t.Fatalf("pending inputs after the cancel = %d, want the firing back as 1", n)
	}
	var enabled bool
	var spent string
	f.QueryRow(t, "SELECT enabled, COALESCE(last_task_id::text,'') FROM issue_wakeup WHERE id=$1",
		util.UUIDToString(rule.ID)).Scan(&enabled, &spent)
	if !enabled || spent != "" {
		t.Fatalf("the rule stayed spent by the cancelled run: enabled=%v last_task_id=%q", enabled, spent)
	}

	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, rule.ID); n != 1 {
		t.Fatalf("queued legs after the pass = %d, want the one-time rule's replacement", n)
	}
	if n := wakeRuns(t, f, rule.ID); n != 2 {
		t.Fatalf("runs of this rule = %d, want the cancelled leg and its replacement", n)
	}

	// Reviving the delivery does not turn a one-time rule into a repeating one:
	// each Stop replaces exactly one run, and nothing fires without a Stop.
	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, wakeLeg(t, f, rule.ID)), actor); err != nil {
		t.Fatal(err)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, rule.ID); n != 1 {
		t.Fatalf("queued legs after the second cancel = %d, want one replacement again", n)
	}
	if n := wakeRuns(t, f, rule.ID); n != 3 {
		t.Fatalf("runs of this rule = %d, want one replacement per Stop", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeRuns(t, f, rule.ID); n != 3 {
		t.Fatalf("a further pass added runs to the one-time rule: %d, want 3", n)
	}
}

// A Stop must never report a cancellation it could not carry through. The recovery
// runs in the same transaction as the status flip, so a cancellation that cannot
// reach its rule rolls the run back to queued instead of committing an orphan —
// which is also what makes the retry safe, rather than landing on a terminal row
// that has already lost its leg.
func TestCancellationThatCannotReturnTheLegDoesNotStopIt(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)

	// Hold the rule row the cancellation has to lock, and give it a deadline it
	// cannot beat.
	guard, err := f.Pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Rollback(context.Background())
	if err := guard.QueryRow(context.Background(), "SELECT id FROM issue_wakeup WHERE id=$1 FOR UPDATE", id).Scan(new(string)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if _, err := f.svc.TaskSvc.CancelTaskByUser(ctx, parseTestUUID(t, leg), actor); err == nil {
		t.Fatal("the Stop reported success while another transaction held its rule")
	}
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='queued'", leg); n != 1 {
		t.Fatalf("the interrupted cancel did not leave the run queued: %d row(s) still queued", n)
	}
	if n := wakeInputs(t, f, id); n != 0 {
		t.Fatalf("the interrupted cancel returned %d inputs, want the whole transaction rolled back", n)
	}
	if err := guard.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The retry needs no manual trigger and no new event: the row was never
	// stranded half-cancelled.
	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
		t.Fatal(err)
	}
	if n := wakeInputs(t, f, id); n != 1 {
		t.Fatalf("the retried Stop left %d inputs, want the firing back", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 1 {
		t.Fatalf("queued legs after the retry = %d, want the replacement", n)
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

// A run a daemon already claimed delivered its prompt, so stopping it is the
// caller's decision and the rule must not resend it.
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

// A rule the runaway guards paused is ended on purpose as well. Re-arming through
// a Stop would restart exactly the chain the pause exists to break, so the
// cancellation stays terminal there too.
func TestCancellingALegOfAPausedRuleStartsNoRun(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	f.Exec(t, "UPDATE issue_wakeup SET enabled=false, paused_reason='loop' WHERE id=$1", id)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg),
		TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}); err != nil {
		t.Fatal(err)
	}
	if n := wakeInputs(t, f, id); n != 0 {
		t.Fatalf("a paused rule took back %d inputs, want 0", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 0 {
		t.Fatalf("the paused rule started %d legs, want none", n)
	}
}

// A workflow hand-off withdraws the previous handler's promise because the card
// moved on with it. That stop stays terminal in both rule modes: re-arming here
// would wake an agent that no longer owns the issue.
func TestHandoffCancelKeepsTheWakeupSpent(t *testing.T) {
	for _, mode := range []string{"continuous", "once"} {
		t.Run(mode, func(t *testing.T) {
			f, s, issue, agent := conditionFixture(t)
			id := wakeReviewerMode(t, f, s, issue, agent, mode).ID
			leg := wakeLeg(t, f, id)

			if _, err := f.svc.TaskSvc.CancelTaskForHandoff(context.Background(), parseTestUUID(t, leg),
				TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}); err != nil {
				t.Fatal(err)
			}
			if n := wakeInputs(t, f, id); n != 0 {
				t.Fatalf("a hand-off put %d inputs back on the %s rule, want 0", n, mode)
			}
			drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
			if n := wakeRuns(t, f, id); n != 1 {
				t.Fatalf("runs of the %s rule = %d, want only the hand-off's cancelled one", mode, n)
			}
		})
	}
}

// A rule that no longer exists has nothing to hand back and nobody to hand it to:
// deleting it is the end of that wake. The refusal must not reach this Stop — a
// cancelled deletion would leave the caller unable to remove the run at all.
func TestCancellingALegOfADeletedRuleStaysTerminal(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	f.Exec(t, "DELETE FROM issue_wakeup WHERE id=$1", util.UUIDToString(id))

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg),
		TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}); err != nil {
		t.Fatalf("stopping a leg whose rule was deleted: %v", err)
	}
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='cancelled'", leg); n != 1 {
		t.Fatalf("the leg is not cancelled: %d row(s)", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND status IN ('queued','deferred') AND dispatched_at IS NULL", issue, agent); n != 0 {
		t.Fatalf("a deleted rule started %d legs, want none", n)
	}
}

// A run that came from no wakeup rule has no trigger to return: assignment, a
// mention, a chat turn or an autopilot started it, and the card keeps that promise
// through its assignee, not through a queue row. The Stop stays a plain Stop — no
// phantom run is invented for it.
func TestCancellingARunWithNoWakeupSourceStartsNothing(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	plain := f.Task(t, agent, testutil.Cols{"issue_id": issue, "status": "queued",
		"runtime_id": testutil.Raw("(SELECT runtime_id FROM agent WHERE id='" + agent + "')")})

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, plain),
		TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}); err != nil {
		t.Fatal(err)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND status IN ('queued','deferred')", issue); n != 0 {
		t.Fatalf("a plain run's Stop left %d queued runs on the card, want none invented", n)
	}
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='cancelled'", plain); n != 1 {
		t.Fatalf("the plain run %s was not cancelled", plain)
	}
}

// The seven-day receipt prune ran ahead of the recovery it is supposed to serve: a
// wake leg left unclaimed for a week lost the very input an explicit Stop hands
// back, so the cancellation committed an orphan again — same end state as the
// incident, just seven days later. The prune now leaves an input alone while the run
// that consumed it can still be stopped before any daemon claims it.
func TestPruningKeepsTheTriggerOfAStoppableRun(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	f.Exec(t, "UPDATE issue_wakeup_receipt SET processed_at = now() - interval '8 days' WHERE task_id=$1", leg)

	// The ordinary scheduler pass runs the existing cleanup; nothing new is added.
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := f.Count(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE task_id=$1", leg); n != 1 {
		t.Fatalf("the prune deleted the input of a still-stoppable run: %d row(s) left", n)
	}
	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
		t.Fatalf("stopping an aged but still-unclaimed leg failed: %v", err)
	}
	if n := wakeInputs(t, f, id); n != 1 {
		t.Fatalf("the aged leg left %d inputs, want the firing back", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 1 {
		t.Fatalf("queued legs after the pass = %d, want the replacement", n)
	}
}

// The exception is bounded to a leg its caller can still stop. Once a daemon has
// claimed the run its input is evidence of a delivery, so the seven-day window still
// closes and retention does not quietly become unbounded.
func TestPruningStillExpiresTheTriggerOfADeliveredRun(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	wakeStart(t, f, leg)
	f.Exec(t, "UPDATE issue_wakeup_receipt SET processed_at = now() - interval '8 days' WHERE task_id=$1", leg)

	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := f.Count(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE task_id=$1", leg); n != 0 {
		t.Fatalf("the prune kept %d input(s) of a run a daemon already claimed", n)
	}
	if n := f.Count(t, "SELECT count(*) FROM issue_wakeup WHERE id=$1", id); n != 1 {
		t.Fatalf("the rule row went missing: %d", n)
	}
}

// The retention is for a wake someone can still take back, not for a wake that was
// ended on purpose. Turning a rule off withdraws its run, so the input it discarded
// belongs to a cancelled row and expires on schedule — otherwise an off rule would
// accumulate inputs forever, and a later edit could hand them to a fresh leg.
func TestPruningDoesNotResurrectTheWakeOfADisabledRule(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	id := wakeReviewer(t, f, s, issue, agent)
	if _, err := s.Disable(context.Background(), issue, id, parseTestUUID(t, f.UserID)); err != nil {
		t.Fatal(err)
	}
	f.Exec(t, "UPDATE issue_wakeup_receipt SET processed_at = now() - interval '8 days' WHERE wakeup_id=$1", util.UUIDToString(id))

	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := f.Count(t, "SELECT count(*) FROM issue_wakeup_receipt WHERE wakeup_id=$1", util.UUIDToString(id)); n != 0 {
		t.Fatalf("the prune kept %d input(s) of a rule that was turned off", n)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeRuns(t, f, id); n != 1 {
		t.Fatalf("runs of the disabled rule = %d, want only the leg its withdrawal took", n)
	}
}

// A firing pruned before this fix, or deleted by hand, cannot be handed back. The
// Stop says so rather than committing the orphan: the run stays queued, so the card
// is still owned, and the refusal names the move that works — wake the rule again,
// then stop the run, which now completes and leaves a replacement leg behind.
func TestStopRefusedWhenTheTriggerIsAlreadyGone(t *testing.T) {
	f, s, issue, agent := conditionFixture(t)
	actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
	id := wakeReviewer(t, f, s, issue, agent)
	leg := wakeLeg(t, f, id)
	f.Exec(t, "DELETE FROM issue_wakeup_receipt WHERE task_id=$1", leg)

	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); !errors.Is(err, ErrWakeLegUnrecoverable) {
		t.Fatalf("stopping the card's only wake with no trigger left returned %v, want the refusal", err)
	}
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='queued'", leg); n != 1 {
		t.Fatalf("the refused Stop did not leave the leg queued: %d row(s)", n)
	}
	if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='cancelled'", leg); n != 0 {
		t.Fatalf("the refused Stop cancelled the row after all: %d", n)
	}

	if err := s.Trigger(context.Background(), issue, id, parseTestUUID(t, f.UserID)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
		t.Fatalf("the Stop after re-arming the rule failed: %v", err)
	}
	drainTick(t, s, parseTestUUID(t, f.WorkspaceID))
	if n := wakeQueuedLegs(t, f, id); n != 1 {
		t.Fatalf("queued legs after the recovery = %d, want the one replacement", n)
	}
}

// The refusal is only for a wake that is genuinely gone. A scheduled rule re-arms on
// its own clock, and a card that still holds another unclaimed run for that agent
// keeps its owner through the platform's join, so neither Stop is blocked by a
// firing nobody kept.
func TestLostTriggerOnlyRefusesAWakeThatIsGone(t *testing.T) {
	for _, holder := range []string{"schedule", "survivor run"} {
		t.Run(holder, func(t *testing.T) {
			f, s, issue, agent := conditionFixture(t)
			actor := TaskCancellationActor{Type: "member", ID: parseTestUUID(t, f.UserID)}
			id := wakeReviewer(t, f, s, issue, agent)
			leg := wakeLeg(t, f, id)
			switch holder {
			case "schedule":
				f.Exec(t, "UPDATE issue_wakeup SET kind='every', interval_seconds=3600, next_fire_at=now()+interval '1 hour' WHERE id=$1", id)
			case "survivor run":
				wakeWaitingRun(t, f, issue, agent, f.UserID)
			}
			f.Exec(t, "DELETE FROM issue_wakeup_receipt WHERE task_id=$1", leg)

			if _, err := f.svc.TaskSvc.CancelTaskByUser(context.Background(), parseTestUUID(t, leg), actor); err != nil {
				t.Fatalf("the Stop of a wake still held by the %s was refused: %v", holder, err)
			}
			if n := f.Count(t, "SELECT count(*) FROM agent_task_queue WHERE id=$1 AND status='cancelled'", leg); n != 1 {
				t.Fatalf("the leg %s was not cancelled: %d row(s)", leg, n)
			}
		})
	}
}
