package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

var ErrRampwayCompletionOwner = errors.New("Rampway binding requires a started run of the delivery owner")

// AuthorizeRampwayCompletionBinding validates a new binding against the delivery
// owner. A stored binding keeps that owner if the issue later goes to review.
func (s *TaskService) AuthorizeRampwayCompletionBinding(ctx context.Context, tx pgx.Tx, workspaceID, projectID, sourceID pgtype.UUID) error {
	_, err := s.rampwayCompletionSource(ctx, tx, workspaceID, projectID, sourceID, true)
	return err
}

func (s *TaskService) rampwayCompletionSource(ctx context.Context, tx pgx.Tx, workspaceID, projectID, sourceID pgtype.UUID, requireAssignee bool) (db.AgentTaskQueue, error) {
	q := s.Queries.WithTx(tx)
	source, err := q.GetAgentTaskInWorkspace(ctx, db.GetAgentTaskInWorkspaceParams{ID: sourceID, WorkspaceID: workspaceID})
	if errors.Is(err, pgx.ErrNoRows) {
		return source, ErrRampwayCompletionOwner
	}
	if err != nil {
		return source, err
	}
	if !source.IssueID.Valid || !source.StartedAt.Valid || source.TriggerEvidenceKind.String == "rampway_completion" {
		return source, ErrRampwayCompletionOwner
	}
	if _, err := q.LockAgentForTaskEnqueue(ctx, source.AgentID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return source, ErrRampwayCompletionOwner
		}
		return source, err
	}
	issue, err := q.LockWakeupIssue(ctx, source.IssueID)
	if errors.Is(err, pgx.ErrNoRows) {
		return source, ErrRampwayCompletionOwner
	}
	if err != nil {
		return source, err
	}
	if issue.WorkspaceID != workspaceID || issue.ProjectID != projectID ||
		(requireAssignee && (issue.AssigneeType.String != "agent" || issue.AssigneeID != source.AgentID)) {
		return source, ErrRampwayCompletionOwner
	}
	return source, nil
}

// EnqueueRampwayCompletion uses the ordinary issue wakeup queue in the caller's
// transaction. The caller commits both the queue item and its consumed receipt.
func (s *TaskService) EnqueueRampwayCompletion(ctx context.Context, tx pgx.Tx, workspaceID, projectID, sourceID, receiptID pgtype.UUID, project, stage, revision string, runID pgtype.UUID) (db.AgentTaskQueue, error) {
	source, err := s.rampwayCompletionSource(ctx, tx, workspaceID, projectID, sourceID, false)
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	q := s.Queries.WithTx(tx)
	issue, err := q.GetIssue(ctx, source.IssueID)
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	if err := guardIssueNotInTriage(ctx, q, issue.ID, OriginDerived); err != nil {
		return db.AgentTaskQueue{}, err
	}
	agent, err := q.GetAgent(ctx, source.AgentID)
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	if agent.WorkspaceID != workspaceID || !agent.RuntimeID.Valid || agent.ArchivedAt.Valid {
		return db.AgentTaskQueue{}, ErrRampwayCompletionOwner
	}
	// The guard must read through the caller's transaction connection. This
	// runs inside the Rampway completion transaction, which already holds the
	// per-run advisory lock: acquiring a second pooled connection here cycles
	// whenever the pool is exhausted by deliveries queued on that same lock
	// (measured by TestRampwayCompletionPersistence — 8 racing deliveries on
	// pgxpool's default MaxConns = max(4, NumCPU) deadlocked the suite).
	if err := guardRunProjectsAccess(ctx, q, issue.WorkspaceID, agent, source.OriginatorUserID, source.AccountableUserID, issue.ProjectID); err != nil {
		return db.AgentTaskQueue{}, err
	}
	evidence, err := json.Marshal(map[string]map[string]string{
		"rampway_completion": {
			"receipt_id": util.UUIDToString(receiptID),
			"run_id":     util.UUIDToString(runID),
			"project":    project,
			"stage":      stage,
			"revision":   revision,
		},
	})
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	note := fmt.Sprintf("Rampway recorded receipt %s for run %s, %s/%s at %s. Reconcile this exact run using read-only Rampway status, active revision and scoped live smoke checks. Do not start a deployment from this continuation.", util.UUIDToString(receiptID), util.UUIDToString(runID), project, stage, revision)
	overlay := s.buildRuntimeMCPOverlay(ctx, source.OriginatorUserID, agent)
	return q.CreateWakeupTask(ctx, db.CreateWakeupTaskParams{
		ID: dbid.NewV7(), AgentID: agent.ID, RuntimeID: agent.RuntimeID, IssueID: issue.ID,
		Priority:         priorityToInt(issue.Priority),
		TriggerSummary:   pgtype.Text{String: "Wakeup: Rampway deployment completed", Valid: true},
		HandoffNote:      pgtype.Text{String: note, Valid: true},
		OriginatorUserID: source.OriginatorUserID, AccountableUserID: source.AccountableUserID,
		OriginatorSource: pgtype.Text{String: "delegation", Valid: true}, DelegatedFromTaskID: source.ID,
		TriggerEvidenceKind:  pgtype.Text{String: "rampway_completion", Valid: true},
		TriggerEvidenceRefID: receiptID, WakeupContext: evidence,
		RuntimeMcpOverlay: overlay.Overlay, RuntimeConnectedApps: overlay.ConnectedApps,
	})
}
