package service

import (
	"context"
	"fmt"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// A queued task is a promise that some agent will still run on this card. It
// stops being one when the card reaches a terminal status, or when the same
// agent already ran a pass that overtook it. Both facts are decided by a
// transition the platform itself performs, so both are cancelled inside that
// transition's own transaction — never by a sweeper, a cadence, or a watchdog.
// The row keeps its trigger and attribution and gains a recorded reason, so a
// cancelled run is always explainable after the fact.
//
// Neither path may touch a run that has begun: MUL-4465 removed the old
// status-driven "cancel every active task" coupling precisely because clicking
// "done" killed work agents were still executing. Stopping an in-flight pass is
// CancelTask's job.

// cancelUnstartedTasksForTerminalIssue cancels every task on an issue that has
// not begun executing, once that issue has reached a terminal lifecycle status.
// Callers run it inside the transaction that wrote the status, through
// StopClosedIssueWakeups, so a card never commits as closed while still
// holding a queued run.
func cancelUnstartedTasksForTerminalIssue(ctx context.Context, q *db.Queries, issue db.Issue) ([]db.AgentTaskQueue, error) {
	cancelled, err := q.CancelUnstartedTasksForTerminalIssue(ctx, db.CancelUnstartedTasksForTerminalIssueParams{
		IssueID:     issue.ID,
		IssueStatus: issue.Status,
	})
	if err != nil {
		return nil, fmt.Errorf("cancel unstarted tasks for closed issue: %w", err)
	}
	return cancelled, nil
}

// CancelSupersededQueuedTasks cancels the queued rows an agent still holds on a
// card that a run of its own has already overtaken, and returns them for the
// caller to settle and broadcast.
//
// "Overtaken" is deliberately narrower than "a newer run finished": a row is
// only dropped when the finished run provably received everything that row was
// going to deliver. A queued row whose trigger or coalesced comments are absent
// from the finished run's delivered_comment_ids receipt still owes those
// instructions to the thread, and reconcileCommentsOnCompletion cannot repay
// them — its replay window starts at the finished run's creation time, so an
// older comment is outside it and cancelling the row would silently lose a
// member's instruction. A wakeup-backed row is excluded outright for the same
// reason in a sharper form: its instruction rides in handoff_note and context,
// not in a comment id, so a mirror wake with no trigger comment satisfies the
// receipt fence vacuously and would be cancelled without any run ever reading
// it. Rows that carry no comment input and no wakeup context (an assignment or
// rerun promise) are the ones a newer completed pass genuinely replaces, and
// those are exactly what the fence keeps.
//
// It runs inside the completing run's transaction so the completion and the
// cleanup commit together: a cancel that failed after the completion committed
// could never be repaired by a later pass, because the superseding run is
// already terminal.
func (s *TaskService) CancelSupersededQueuedTasks(ctx context.Context, qtx *db.Queries, completed db.AgentTaskQueue) ([]db.AgentTaskQueue, error) {
	if !completed.IssueID.Valid || !completed.CreatedAt.Valid {
		return nil, nil
	}
	cancelled, err := qtx.CancelQueuedTasksSupersededByRun(ctx, db.CancelQueuedTasksSupersededByRunParams{
		IssueID:             completed.IssueID,
		AgentID:             completed.AgentID,
		NewerTaskID:         completed.ID,
		NewerTaskCreatedAt:  completed.CreatedAt,
		DeliveredCommentIds: completed.DeliveredCommentIds,
	})
	if err != nil {
		return nil, fmt.Errorf("cancel superseded queued tasks: %w", err)
	}
	return cancelled, nil
}
