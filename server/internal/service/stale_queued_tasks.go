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

// cancelSupersededQueuedTasks uses the claim's durable delivery receipt, never
// the enqueue-time comment plan. A missing trigger or coalesced comment must
// stay queued: completion replay cannot recover instructions which predate
// the newer run. A wakeup, manual rerun or other separate instruction has no
// equivalent comment receipt and must not be retired on start.
//
// The claim-aware start path calls this only after winning the transition
// for the same dispatch generation. Legacy starts cannot prove which claim
// the daemon acknowledged and leave this cleanup to completion.
func cancelSupersededQueuedTasks(ctx context.Context, qtx *db.Queries, newer db.AgentTaskQueue, atStart bool) ([]db.AgentTaskQueue, error) {
	if !newer.IssueID.Valid || !newer.CreatedAt.Valid || (atStart && len(newer.DeliveredCommentIds) == 0) {
		return nil, nil
	}
	cancelled, err := qtx.CancelQueuedTasksSupersededByRun(ctx, db.CancelQueuedTasksSupersededByRunParams{
		AtStart:             atStart,
		IssueID:             newer.IssueID,
		AgentID:             newer.AgentID,
		NewerTaskID:         newer.ID,
		NewerTaskCreatedAt:  newer.CreatedAt,
		DeliveredCommentIds: newer.DeliveredCommentIds,
	})
	if err != nil {
		return nil, fmt.Errorf("cancel superseded queued tasks: %w", err)
	}
	return cancelled, nil
}
