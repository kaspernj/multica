package handler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/testutil"
)

type rejectIssueRearmTxStarter struct{ service.TxStarter }

func (s rejectIssueRearmTxStarter) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.TxStarter.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return rejectIssueRearmTx{Tx: tx}, nil
}

type rejectIssueRearmTx struct{ pgx.Tx }

func (tx rejectIssueRearmTx) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	if strings.Contains(query, "-- name: RearmCancelledIssueLeg :one") {
		return errRow{err: errors.New("injected replacement insert failure")}
	}
	return tx.Tx.QueryRow(ctx, query, args...)
}

func TestCancelTaskByUser_RearmsLastIssueLeg(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}

	for _, origin := range []string{"direct", "wakeup", "capped_wakeup"} {
		t.Run(origin, func(t *testing.T) {
			ctx := context.Background()
			agentID := createHandlerTestAgent(t, "Rearm "+origin, []byte("[]"))
			observerID := createHandlerTestAgent(t, "Observe "+origin, []byte("[]"))
			issueID := dbfx.Issue(t, "re-arm "+origin, testutil.Cols{"status": "in_progress"})
			issue, member := parseUUID(issueID), parseUUID(testUserID)
			svc := service.IssueWakeupService{Tasks: testHandler.TaskService}
			observer, err := svc.Create(ctx, issue, member, pgtype.UUID{}, service.WakeupInput{
				AgentID: observerID, Kind: "event", Mode: "continuous",
				EventTypes: []string{"task.cancelled", "task.queued"}, Instruction: "Observe the queue",
			})
			if err != nil {
				t.Fatal(err)
			}
			var sourceRule pgtype.UUID
			var sourceTask string
			switch origin {
			case "direct":
				dbfx.QueryRow(t, `
				INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status, handoff_note, workflow_step)
				VALUES ($1, (SELECT runtime_id FROM agent WHERE id = $1), $2, 'queued', 'Continue', 'in_progress')
				RETURNING id
				`, agentID, issueID).Scan(&sourceTask)
			case "wakeup", "capped_wakeup":
				input := service.WakeupInput{
					AgentID: agentID, Kind: "at", Mode: "once", AfterSeconds: 3600, Instruction: "Continue",
				}
				if origin == "capped_wakeup" {
					input.Kind, input.Mode, input.AfterSeconds = "event", "continuous", 0
					input.EventTypes, input.MaxFires = []string{"comment.created"}, 1
				}
				rule, err := svc.Create(ctx, issue, member, pgtype.UUID{}, input)
				if err != nil {
					t.Fatal(err)
				}
				sourceRule = rule.ID
				if err := svc.Trigger(ctx, issue, rule.ID, member); err != nil {
					t.Fatal(err)
				}
				var enabled bool
				dbfx.QueryRow(t, "SELECT last_task_id,enabled FROM issue_wakeup WHERE id=$1", rule.ID).Scan(&sourceTask, &enabled)
				if enabled {
					t.Fatal("expected source rule to have spent its only firing")
				}
			}
			countReceipt := func(taskID, event string) int {
				return dbfx.Count(t, `SELECT count(*) FROM issue_wakeup_receipt
					WHERE wakeup_id=$1 AND payload->>'task_id'=$2 AND event_type=$3`, observer.ID, taskID, event)
			}
			countReplacements := func() int {
				return dbfx.Count(t, `SELECT count(*) FROM agent_task_queue
					WHERE context->>'rearmed_from_task_id'=$1`, sourceTask)
			}
			cancel := func(h *Handler) *httptest.ResponseRecorder {
				req := cancelTaskByUserRequest(t, testUserID, sourceTask)
				if sourceRule.Valid {
					req.URL.RawQuery = "rearm_last_wake_leg=true"
				}
				w := httptest.NewRecorder()
				h.CancelTaskByUser(w, req)
				return w
			}
			if queued, cancelled := countReceipt(sourceTask, "task.queued"), countReceipt(sourceTask, "task.cancelled"); queued != 1 || cancelled != 0 {
				t.Fatalf("before Stop: source queued/cancelled receipts = %d/%d", queued, cancelled)
			}

			// Fail only this handler's replacement INSERT. Stop must roll
			// back the old row and its native receipt without a table lock.
			withFailure := *testHandler
			withFailure.TaskService = service.NewTaskService(testHandler.Queries,
				rejectIssueRearmTxStarter{TxStarter: testPool}, testHandler.TaskService.Hub, testHandler.TaskService.Bus)
			if w := cancel(&withFailure); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "injected replacement insert failure") {
				t.Fatalf("forced replacement failure: %d %s", w.Code, w.Body.String())
			}
			if status, cancelled, replacements := taskStatus(t, sourceTask), countReceipt(sourceTask, "task.cancelled"), countReplacements(); status != "queued" || cancelled != 0 || replacements != 0 {
				t.Fatalf("after rollback: status=%s cancelled receipts=%d replacements=%d", status, cancelled, replacements)
			}

			if w := cancel(testHandler); w.Code != http.StatusOK {
				t.Fatalf("Stop: %d %s", w.Code, w.Body.String())
			}
			var replacementID, replacementStatus string
			var sameInput bool
			dbfx.QueryRow(t, `
				SELECT replacement.id, replacement.status,
				    (replacement.context - 'rearmed_from_task_id') = COALESCE(source.context, '{}'::jsonb)
				    AND replacement.handoff_note IS NOT DISTINCT FROM source.handoff_note
				    AND replacement.workflow_step IS NOT DISTINCT FROM source.workflow_step
				    AND replacement.originator_user_id IS NOT DISTINCT FROM source.originator_user_id
				    AND replacement.trigger_evidence_ref_id IS NOT DISTINCT FROM source.trigger_evidence_ref_id
				FROM agent_task_queue source
				JOIN agent_task_queue replacement ON replacement.context->>'rearmed_from_task_id'=source.id::text
				WHERE source.id=$1
			`, sourceTask).Scan(&replacementID, &replacementStatus, &sameInput)
			cancelled := countReceipt(sourceTask, "task.cancelled")
			queued := countReceipt(replacementID, "task.queued")
			if taskStatus(t, sourceTask) != "cancelled" || replacementStatus != "queued" || !sameInput || cancelled != 1 || queued != 1 {
				t.Fatalf("after Stop: replacement status=%s same input=%t cancelled receipts=%d replacement queued receipts=%d",
					replacementStatus, sameInput, cancelled, queued)
			}
			if sourceRule.Valid {
				replacement, err := testHandler.Queries.GetAgentTask(ctx, parseUUID(replacementID))
				if err != nil {
					t.Fatal(err)
				}
				if err := svc.CheckClaim(ctx, replacement); err != nil {
					t.Fatalf("replacement rejected by wakeup claim validation: %v", err)
				}
			}
			if w := cancel(testHandler); w.Code != http.StatusOK || countReplacements() != 1 {
				t.Fatalf("repeated Stop created extra work: %d %s", w.Code, w.Body.String())
			}
			withdraw := cancelTaskByUserRequest(t, testUserID, replacementID)
			withdraw.URL.RawQuery = "allow_last_wake_leg=true&rearm_last_wake_leg=true"
			w := httptest.NewRecorder()
			testHandler.CancelTaskByUser(w, withdraw)
			if count := dbfx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE context->>'rearmed_from_task_id'=$1", replacementID); w.Code != http.StatusOK || count != 0 || taskStatus(t, replacementID) != "cancelled" {
				t.Fatalf("intentional withdrawal: response=%d replacement count=%d", w.Code, count)
			}
			t.Logf("%s source %s: queued receipt=1, cancellation receipt=0; rollback preserved both; committed Stop cancellation receipt=1, replacement %s queued receipt=1", origin, sourceTask, replacementID)
		})
	}
}

func TestDeleteIssue_DoesNotRearmQueuedIssueLeg(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	agentID := createHandlerTestAgent(t, "Delete queued leg", []byte("[]"))
	issueID := dbfx.Issue(t, "delete queued leg")
	var taskID string
	dbfx.QueryRow(t, `
		INSERT INTO agent_task_queue (agent_id, runtime_id, issue_id, status)
		VALUES ($1, (SELECT runtime_id FROM agent WHERE id = $1), $2, 'queued')
		RETURNING id
	`, agentID, issueID).Scan(&taskID)
	// The delete endpoint withdraws active work through this bulk path
	// before deleting the issue and cascading its queue history.
	if err := testHandler.TaskService.CancelTasksForIssue(context.Background(), parseUUID(issueID)); err != nil {
		t.Fatal(err)
	}
	if status := taskStatus(t, taskID); status != "cancelled" {
		t.Fatalf("bulk withdrawal left status %s", status)
	}
	if got := dbfx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE context->>'rearmed_from_task_id'=$1", taskID); got != 0 {
		t.Fatalf("bulk withdrawal created %d replacement legs", got)
	}
	req := withURLParam(newRequest(http.MethodDelete, "/", nil), "id", issueID)
	w := httptest.NewRecorder()
	testHandler.DeleteIssue(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", w.Code, w.Body.String())
	}
	if got := dbfx.Count(t, "SELECT count(*) FROM agent_task_queue WHERE context->>'rearmed_from_task_id'=$1", taskID); got != 0 {
		t.Fatalf("delete created %d replacement legs", got)
	}
}
