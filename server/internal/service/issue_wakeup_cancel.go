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
)

// A run a wakeup rule queued is the card's only live proof that the agent still
// owes it a look. Dispatch consumes the firing's receipts when it creates the run,
// so stopping that run used to end the firing too: no queued run, no pending
// input, no event left that could recover the card. An explicit Stop now gives the
// inputs back to their rule inside the same transaction that cancels the run, so a
// cancellation either carries its recovery or does not happen at all, and the
// rule's next dispatch pass decides what the input is still worth.

// wakeLegRule returns the rule a run was started from, and whether that run had
// not reached a daemon yet at the moment it was read. It runs inside the
// cancellation transaction, before the task row is locked, so the caller knows
// whether it has to take the rule lock at all. The delivered-ness is proved again
// on the row the cancellation returns; this is only the lock-ordering hint.
func wakeLegRule(ctx context.Context, q *db.Queries, taskID pgtype.UUID) (pgtype.UUID, bool, error) {
	task, err := q.GetAgentTask(ctx, taskID)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgtype.UUID{}, false, nil
	}
	if err != nil {
		return pgtype.UUID{}, false, err
	}
	if !task.IssueID.Valid || task.DispatchedAt.Valid || task.StartedAt.Valid {
		return pgtype.UUID{}, false, nil
	}
	var source struct {
		WakeupID string `json:"wakeup_id"`
	}
	if len(task.Context) == 0 || json.Unmarshal(task.Context, &source) != nil || source.WakeupID == "" {
		return pgtype.UUID{}, false, nil
	}
	id, err := wakeupUUID(source.WakeupID)
	if err != nil {
		return pgtype.UUID{}, false, nil
	}
	return id, true, nil
}

// lockWakeLegForRearm takes the rule row a cancelled run belongs to, before the
// task row is touched. Dispatch locks in the same direction — LockIssueWakeup
// first, then agent_task_queue through FindPendingWakeupTask and
// CancelUnstartedWakeupTasks — so a cancellation that cancelled first and reached
// for the rule afterwards would cross that order and deadlock against a dispatch
// of the same rule. It returns nil when the run is not a wake leg at all, so an
// ordinary Stop pays no wakeup cost.
func lockWakeLegForRearm(ctx context.Context, q *db.Queries, taskID pgtype.UUID) (*db.IssueWakeup, error) {
	id, leg, err := wakeLegRule(ctx, q, taskID)
	if err != nil || !leg {
		return nil, err
	}
	w, err := q.LockIssueWakeup(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		// The rule is gone; its receipts went with it and there is nothing to
		// hand back. The cancellation itself must still go through.
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock wakeup of the cancelled run: %w", err)
	}
	return &w, nil
}

// ErrWakeLegUnrecoverable reports an explicit Stop that would leave a card with
// neither a wake run nor a trigger: the run is still unclaimed, but the firing it
// was built from is no longer anywhere the rule could deliver it, and nothing else
// holds that wake. The cancellation is refused so the stoppable run stays queued.
// The caller then has two real moves: wake the rule again ("multica issue wakeup
// trigger") and stop the run, or turn the wakeup off first, which is how a wake is
// ended on purpose and stays final either way.
var ErrWakeLegUnrecoverable = errors.New("wake leg has no trigger left to recover")

// wakeLegLost answers a Stop that found none of the cancelled run's inputs left to
// hand back. Losing them is harmless while the wake survives without them, and is
// exactly the orphan this path exists to prevent when it does not.
func wakeLegLost(ctx context.Context, q *db.Queries, w *db.IssueWakeup, cancelled db.AgentTaskQueue, spentByThisRun bool) error {
	// A scheduled rule re-arms from its own clock, so this firing was not the wake.
	// A one-time rule has no clock to fall back on, and an event rule only has the
	// events still to come — which a card with no live run does not generate.
	if !spentByThisRun && w.Kind != "event" && w.Enabled && w.NextFireAt.Valid {
		return nil
	}
	live, err := q.HasUndeliveredWakeForRearm(ctx, db.HasUndeliveredWakeForRearmParams{
		WakeupID: w.ID, IssueID: w.IssueID, AgentID: w.AgentID, ExceptTaskID: cancelled.ID,
	})
	if err != nil {
		return fmt.Errorf("check the wakeup of the cancelled run: %w", err)
	}
	if live {
		return nil
	}
	return fmt.Errorf("%w: wakeup %s on issue %s holds no unclaimed input and no other queued run — wake it again before stopping this run, or turn the wakeup off to end the wake",
		ErrWakeLegUnrecoverable, util.UUIDToString(w.ID), util.UUIDToString(cancelled.IssueID))
}

// rearmCancelledWakeLeg returns the cancelled run's inputs to the rule that
// started them, and is called only with that rule already locked and the run
// already cancelled in the same transaction.
//
// Only a run no daemon ever claimed is recoverable: a claimed run delivered its
// prompt, so its stop is the caller's decision and the firing was spent. A rule
// that was turned off, deleted or paused keeps the cancellation terminal too —
// otherwise the Stop would resurrect a wake someone ended on purpose, and it would
// do it silently, which is the failure this whole path exists to remove.
//
// A one-time rule needs one more thing: starting a run is its single delivery, so
// its own guard drops any input that comes back. When that delivery was the run
// being cancelled, the delivery never happened, so the rule is spent by this row
// and is revived with it.
//
// Inputs are only released when the rule can still deliver them, and a Stop that
// finds nothing left to release is refused unless the wake is held elsewhere, so no
// cancellation can report a successful Stop that left the card with neither a run
// nor a pending trigger.
func rearmCancelledWakeLeg(ctx context.Context, q *db.Queries, w *db.IssueWakeup, cancelled db.AgentTaskQueue) (int64, error) {
	if w == nil || cancelled.DispatchedAt.Valid || cancelled.StartedAt.Valid {
		return 0, nil
	}
	if w.DisabledAt.Valid || w.PausedReason.Valid {
		return 0, nil
	}
	// A running rule takes its inputs back as they are; a one-time rule is only
	// revived by the run that spent it, matched on the row the cancel returned.
	spentByThisRun := w.Mode == "once" && !w.Enabled && w.LastTaskID.Valid && w.LastTaskID.Bytes == cancelled.ID.Bytes
	if !w.Enabled && !spentByThisRun {
		return 0, nil
	}
	inputs, err := q.RearmCancelledWakeupReceipts(ctx, db.RearmCancelledWakeupReceiptsParams{
		WakeupID: w.ID, TaskID: cancelled.ID,
	})
	if err != nil {
		return 0, fmt.Errorf("return the cancelled run's inputs to its wakeup: %w", err)
	}
	if inputs == 0 {
		return 0, wakeLegLost(ctx, q, w, cancelled, spentByThisRun)
	}
	if spentByThisRun {
		revived, err := q.RearmSpentOnceWakeup(ctx, db.RearmSpentOnceWakeupParams{ID: w.ID, TaskID: cancelled.ID})
		if err != nil {
			return 0, fmt.Errorf("rearm the one-time wakeup: %w", err)
		}
		// The rule was locked for the whole transaction, so a row that no longer
		// matches is a state this path must not guess about: fail, and let the
		// cancellation roll back with it rather than report a lost wake as stopped.
		if revived == 0 {
			return 0, fmt.Errorf("rearm the one-time wakeup: rule %s no longer holds the cancelled run", util.UUIDToString(w.ID))
		}
	}
	return inputs, nil
}
