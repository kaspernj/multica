package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

type inspectTaskStartCommit struct {
	TxStarter
	beforeCommit func(pgx.Tx) error
}

func (s inspectTaskStartCommit) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.TxStarter.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return inspectedTaskStartTx{Tx: tx, beforeCommit: s.beforeCommit}, nil
}

type inspectedTaskStartTx struct {
	pgx.Tx
	beforeCommit func(pgx.Tx) error
}

func (tx inspectedTaskStartTx) Commit(ctx context.Context) error {
	if err := tx.beforeCommit(tx.Tx); err != nil {
		return err
	}
	return tx.Tx.Commit(ctx)
}

func TestClaimStartCancelsOnlyOlderQueuedWorkCoveredByClaimReceipt(t *testing.T) {
	f := newStaleRunFixture(t)
	ctx := context.Background()
	agentID := util.MustParseUUID(f.agentID)
	covered := f.seedComment(t, "already in the newer payload")
	coalesced := f.seedComment(t, "also in the newer payload")
	unread := f.seedComment(t, "unique input")
	runner := f.seedStaleRun(t, "queued", time.Hour, util.UUIDToString(covered))
	if _, err := f.pool.Exec(ctx, `UPDATE agent_runtime SET last_seen_at = now() WHERE id = $1`, f.runtimeID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE agent_task_queue SET coalesced_comment_ids = ARRAY[$2::uuid] WHERE id = $1`, runner, coalesced); err != nil {
		t.Fatal(err)
	}
	claimed, err := f.svc.ClaimTask(ctx, agentID)
	if err != nil || claimed == nil || claimed.ID != runner {
		t.Fatalf("claim newer run: %v, %v", claimed, err)
	}

	var otherAgent pgtype.UUID
	if err := f.pool.QueryRow(ctx, `
		INSERT INTO agent (workspace_id, name, runtime_mode, runtime_config, runtime_id, owner_id)
		VALUES ($1, 'other agent', 'cloud', '{}', $2, $3) RETURNING id`,
		f.workspaceID, f.runtimeID, f.userID).Scan(&otherAgent); err != nil {
		t.Fatal(err)
	}

	seedSibling := func(owner pgtype.UUID, status string, trigger pgtype.UUID, inputs []pgtype.UUID) pgtype.UUID {
		t.Helper()
		var id pgtype.UUID
		if err := f.pool.QueryRow(ctx, `
			INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, created_at,
				trigger_comment_id, coalesced_comment_ids, started_at, trigger_evidence_kind, context)
			VALUES ($1, $2, $3, $4, now() - interval '2 hours', $5,
				COALESCE($6::uuid[], '{}'), CASE WHEN $4 = 'running' THEN now() END,
				CASE WHEN $5::uuid IS NOT NULL THEN 'comment' END,
				CASE WHEN $4 = 'deferred' THEN '{"issue_queue_wait":true}'::jsonb END)
			RETURNING id`, owner, f.runtimeID, f.issueID, status, trigger, inputs).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}

	obsolete := seedSibling(agentID, "queued", coalesced, []pgtype.UUID{covered})
	keep := map[pgtype.UUID]string{
		seedSibling(agentID, "queued", unread, nil):                          "deferred",
		seedSibling(agentID, "deferred", coalesced, []pgtype.UUID{unread}):   "deferred",
		seedSibling(agentID, "queued", pgtype.UUID{}, nil):                   "deferred",
		seedSibling(otherAgent, "queued", covered, []pgtype.UUID{coalesced}): "queued",
		seedSibling(agentID, "running", covered, nil):                        "running",
		seedSibling(agentID, "dispatched", unread, nil):                      "dispatched",
	}
	claim := db.LockAgentTaskStartClaimParams{ID: runner, RuntimeID: claimed.RuntimeID, DispatchedAt: claimed.DispatchedAt}
	rollback := errors.New("test rejected start commit")
	startWithInspection := func(want string, commitErr error) error {
		t.Helper()
		f.svc.TxStarter = inspectTaskStartCommit{TxStarter: f.pool, beforeCommit: func(tx pgx.Tx) error {
			if got := staleTaskStatusInTx(t, tx, runner); got != "running" {
				t.Fatalf("starting task before commit = %q, want running", got)
			}
			if got := staleTaskStatusInTx(t, tx, obsolete); got != want {
				t.Fatalf("equivalent queued task before start commit = %q, want %q", got, want)
			}
			for id, status := range keep {
				if got := staleTaskStatusInTx(t, tx, id); got != status {
					t.Errorf("sibling %s before commit = %q, want %q", util.UUIDToString(id), got, status)
				}
			}
			return commitErr
		}}
		_, err := f.svc.StartTaskForClaim(ctx, claim, TaskStartCapabilities{RunBudget: []byte("{}")})
		f.svc.TxStarter = f.pool
		return err
	}
	if err := startWithInspection("queued", rollback); !errors.Is(err, rollback) {
		t.Fatalf("expected rollback before finalizing receipt: %v", err)
	}

	finalize := func(task db.AgentTaskQueue) {
		t.Helper()
		_, err := f.svc.FinalizeTaskClaim(ctx, task, db.CreateTaskTokenParams{
			ID: dbid.NewV7(), TokenHash: util.UUIDToString(dbid.NewV7()), TaskID: runner,
			AgentID: agentID, WorkspaceID: util.MustParseUUID(f.workspaceID), UserID: util.MustParseUUID(f.userID),
			ExpiresAt: pgtype.Timestamptz{Time: time.Now().Add(time.Hour), Valid: true},
		}, []pgtype.UUID{covered, coalesced}, true, nil, nil)
		if err != nil {
			t.Fatalf("finalize claim receipt: %v", err)
		}
	}
	finalize(*claimed)

	// A reclaimed dispatch must not inherit the previous generation's receipt.
	if _, err := f.pool.Exec(ctx, `
		UPDATE agent_task_queue
		SET dispatched_at = now() - interval '1 minute', prepare_lease_expires_at = now()
		WHERE id = $1`, runner); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := f.svc.Queries.ReclaimStaleDispatchedTaskForRuntime(ctx, db.ReclaimStaleDispatchedTaskForRuntimeParams{
		RuntimeID: claimed.RuntimeID, ClaimRecoverySecs: 30, RuntimeStaleSecs: 30, PrepareLeaseSecs: 60,
	})
	if err != nil || reclaimed.ID != runner {
		t.Fatalf("reclaim newer run: %s, %v", util.UUIDToString(reclaimed.ID), err)
	}
	claim.DispatchedAt = reclaimed.DispatchedAt
	if err := startWithInspection("queued", rollback); !errors.Is(err, rollback) {
		t.Fatalf("expected rollback before finalizing reclaimed receipt: %v", err)
	}
	finalize(reclaimed)
	if err := startWithInspection("cancelled", rollback); !errors.Is(err, rollback) {
		t.Fatalf("expected rollback after settling equivalent work: %v", err)
	}
	if got := taskStatus(t, f.pool, obsolete); got != "queued" {
		t.Fatalf("equivalent queued task after rollback = %q, want queued", got)
	}
	if got := taskStatus(t, f.pool, runner); got != "dispatched" {
		t.Fatalf("starting task after rollback = %q, want dispatched", got)
	}
	if err := startWithInspection("cancelled", nil); err != nil {
		t.Fatalf("commit task start: %v", err)
	}

	ev := f.readCancelledEvidence(t, obsolete)
	stamp, _ := ev.context["stale_queued_cancel"].(map[string]any)
	if ev.status != "cancelled" || ev.reason != "superseded_by_newer_run" || ev.cancelledBy != "system" ||
		!ev.hasEnd || stamp["superseded_by_task_id"] != util.UUIDToString(runner) || stamp["superseding_transition"] != "started" {
		t.Fatalf("cancelled task missing durable evidence: %+v", ev)
	}
}
