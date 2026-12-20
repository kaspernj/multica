package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

// Check eligibility again under lock so a claim racing Stop cannot re-arm a
// prompt the daemon already received.
func prepareIssueCancellation(ctx context.Context, q *db.Queries, id pgtype.UUID, protectWakeLeg bool) (*db.AgentTaskQueue, error) {
	before, err := q.GetAgentTask(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !before.IssueID.Valid || before.ChatSessionID.Valid || before.AutopilotRunID.Valid ||
		(before.Status != "queued" && before.Status != "deferred") || before.DispatchedAt.Valid || before.StartedAt.Valid {
		return nil, nil
	}
	if _, err := q.LockAgentForTaskEnqueue(ctx, before.AgentID); err != nil {
		return nil, fmt.Errorf("lock cancellation agent: %w", err)
	}
	if err := q.LockIssueCancellationQueue(ctx, db.LockIssueCancellationQueueParams{
		IssueID: before.IssueID, AgentID: before.AgentID,
	}); err != nil {
		return nil, fmt.Errorf("lock issue cancellation queue: %w", err)
	}
	leg, err := q.LockUnclaimedIssueLeg(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock unclaimed issue run: %w", err)
	}

	var input struct {
		WakeupID  string `json:"wakeup_id"`
		QueueWait bool   `json:"issue_queue_wait"`
	}
	if len(leg.Context) > 0 {
		if err := json.Unmarshal(leg.Context, &input); err != nil {
			return nil, fmt.Errorf("read unclaimed issue run input: %w", err)
		}
	}
	_, err = q.LockQueuedIssueRunSurvivor(ctx, db.LockQueuedIssueRunSurvivorParams{
		IssueID: leg.IssueID, AgentID: leg.AgentID, CancelledID: id,
	})
	if err == nil {
		return nil, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("check queued issue run survivor: %w", err)
	}
	if protectWakeLeg && input.WakeupID != "" {
		return nil, ErrLastQueuedWakeLeg
	}
	if leg.Status == "queued" || input.QueueWait {
		return &leg, nil
	}
	return nil, nil
}

func rearmCancelledIssueLeg(ctx context.Context, q *db.Queries, original *db.AgentTaskQueue) (db.AgentTaskQueue, error) {
	issue, err := q.GetIssue(ctx, original.IssueID)
	if err != nil {
		return db.AgentTaskQueue{}, fmt.Errorf("load issue for re-arm: %w", err)
	}
	agent, err := q.GetAgent(ctx, original.AgentID)
	if err != nil {
		return db.AgentTaskQueue{}, fmt.Errorf("load agent for re-arm: %w", err)
	}
	if err := guardRunProjectsAccess(ctx, q, issue.WorkspaceID, agent, original.OriginatorUserID, original.AccountableUserID, issue.ProjectID); err != nil {
		if errors.Is(err, ErrProjectAccessDenied) {
			return db.AgentTaskQueue{}, nil
		}
		return db.AgentTaskQueue{}, err
	}
	task, err := q.RearmCancelledIssueLeg(ctx, db.RearmCancelledIssueLegParams{
		NewID: dbid.NewV7(), CancelledID: original.ID,
		RuntimeMcpOverlay: original.RuntimeMcpOverlay, RuntimeConnectedApps: original.RuntimeConnectedApps,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// Closed issues, retired wakeups and terminal acknowledgements must
		// not recreate work.
		return db.AgentTaskQueue{}, nil
	}
	if err != nil {
		return db.AgentTaskQueue{}, fmt.Errorf("re-arm cancelled issue run: %w", err)
	}
	return task, nil
}
