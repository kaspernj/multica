package service

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// RearmCancelledLeg returns the inputs a cancelled run had consumed back to the
// wakeup rule that started it and reports how many inputs came back.
//
// A queued wakeup run is a card's only live proof that the agent still owes it a
// look: dispatch consumes the firing's receipts when it creates the run, and
// nothing revisits them afterwards. Cancelling that row was therefore terminal
// and silent — no event re-opens the rule, so a card whose only queued leg was
// cancelled lost its wake with no trace and needed a manual trigger per card.
//
// Giving the receipts back turns the cancellation into a re-queue, and lets the
// rule's existing guards decide what the input is still worth: a turned-off or
// closed rule drops it, a `once` rule has spent itself, and a run of the agent
// that is already waiting to start takes it along instead of starting a second
// one. So cancelling a duplicate collapses into the survivor and only a card left
// without any leg starts a run.
//
// The caller must have proved the run never reached a daemon; a prompt that was
// already delivered is not the rule's to re-send.
func (s *IssueWakeupService) RearmCancelledLeg(ctx context.Context, task db.AgentTaskQueue) (int, error) {
	var source struct {
		ID string `json:"wakeup_id"`
	}
	if err := json.Unmarshal(task.Context, &source); err != nil || source.ID == "" {
		return 0, nil
	}
	wakeupID, err := wakeupUUID(source.ID)
	if err != nil {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := s.Tasks.TxStarter.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// Receipts are the only rows locked here. Dispatch reaches them behind the
	// rule row, so a cancel that also held the task, issue or rule row could
	// cross with it.
	tag, err := tx.Exec(ctx, `
		UPDATE issue_wakeup_receipt SET processed_at=NULL, task_id=NULL
		WHERE wakeup_id=$1 AND task_id=$2 AND processed_at IS NOT NULL`,
		wakeupID, task.ID)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// rearmCancelledWakeupLeg returns a cancelled run's wakeup inputs to their rule.
// It never fails the cancellation: the row is already terminal, and a rule that
// cannot be re-armed leaves the card exactly as cancellation did before.
func (s *TaskService) rearmCancelledWakeupLeg(ctx context.Context, task db.AgentTaskQueue) {
	if !task.IssueID.Valid || task.DispatchedAt.Valid || task.StartedAt.Valid {
		return
	}
	rearmed, err := (&IssueWakeupService{Tasks: s}).RearmCancelledLeg(ctx, task)
	if err != nil {
		slog.Warn("cancel task: could not return the run's inputs to its wakeup",
			"task_id", util.UUIDToString(task.ID),
			"issue_id", util.UUIDToString(task.IssueID),
			"error", err)
		return
	}
	if rearmed > 0 {
		slog.Info("cancel task: wakeup re-armed for the cancelled run",
			"task_id", util.UUIDToString(task.ID),
			"issue_id", util.UUIDToString(task.IssueID),
			"inputs", rearmed)
	}
}
