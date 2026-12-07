package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// MUL-4465 removed the implicit coupling between an issue status write and
// CancelAgentTasksByIssue, which killed work agents were executing. What that
// protected is a run that has BEGUN, and that half holds verbatim: dispatched,
// running and waiting_local_directory rows survive a flip to `cancelled`, on the
// single and the batch path alike.
//
// STOE-3000 narrows the not-yet-started half. A queued or deferred row on a card
// that is now done or cancelled is no longer a promise anyone intends to keep,
// and because claims order priority then FIFO it is the next thing its agent
// spends a concurrency slot on. StopClosedIssueWakeups cancels those rows in the
// same transaction as the status write, recorded rather than deleted. Deleting an
// issue still cancels every active state (covered elsewhere), and CancelTask is
// still the only way to interrupt a run that has begun.
var inFlightTaskStatuses = []string{"dispatched", "running", "waiting_local_directory"}

// unstartedTaskStatuses are the rows a terminal status retires. `deferred` counts
// as unstarted: its fire_at has not arrived, so nothing is interrupted.
var unstartedTaskStatuses = []string{"queued", "deferred"}

// insertIssueTaskWithStatus inserts one active task for the agent on the issue
// in the given status, populating the per-status columns the schema expects
// (started_at for running, fire_at for deferred, wait_reason for
// waiting_local_directory), and registers cleanup.
func insertIssueTaskWithStatus(t *testing.T, agentID, issueID, status string) string {
	t.Helper()
	var startedAt, fireAt, waitReason any // nil => SQL NULL
	switch status {
	case "running":
		startedAt = time.Now()
	case "deferred":
		fireAt = time.Now().Add(time.Hour)
	case "waiting_local_directory":
		waitReason = "waiting for local directory"
	}
	var taskID string
	if err := testPool.QueryRow(context.Background(), `
		INSERT INTO agent_task_queue (agent_id, runtime_id, status, priority, issue_id, started_at, fire_at, wait_reason)
		VALUES ($1, (SELECT runtime_id FROM agent WHERE id = $1), $2, 0, $3, $4, $5, $6)
		RETURNING id
	`, agentID, status, issueID, startedAt, fireAt, waitReason).Scan(&taskID); err != nil {
		t.Fatalf("insert %s task: %v", status, err)
	}
	t.Cleanup(func() { testPool.Exec(context.Background(), `DELETE FROM agent_task_queue WHERE id = $1`, taskID) })
	return taskID
}

// TestUpdateIssueCancelStatusDoesNotCancelActiveTasks locks in the in-flight half
// of MUL-4465: moving an issue to `cancelled` does not stop the runs agents are
// executing. A user clicking "cancel" has no expectation that it interrupts
// running tasks. The unrelated @-mention run for a different agent is running too
// and must survive on the same grounds.
func TestUpdateIssueCancelStatusDoesNotCancelActiveTasks(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}

	ownerAgent := createHandlerTestAgent(t, "CancelStatusNoCancelOwner", []byte("[]"))
	mentionAgent := createHandlerTestAgent(t, "CancelStatusNoCancelMention", []byte("[]"))

	for i, status := range inFlightTaskStatuses {
		t.Run(status, func(t *testing.T) {
			issueID := insertAgentAssignedIssue(t, ownerAgent, 92130+i, "cancel-status-no-cancel-"+status)
			ownerTask := insertIssueTaskWithStatus(t, ownerAgent, issueID, status)
			mentionTask := insertRunningIssueTask(t, mentionAgent, issueID)

			w := httptest.NewRecorder()
			req := newRequest("PUT", "/api/issues/"+issueID, map[string]any{
				"status": "cancelled",
			})
			req = withURLParam(req, "id", issueID)
			testHandler.UpdateIssue(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("UpdateIssue cancel: expected 200, got %d: %s", w.Code, w.Body.String())
			}

			if got := taskStatus(t, ownerTask); got != status {
				t.Fatalf("assignee's %s task must survive issue → cancelled, got status %q", status, got)
			}
			if got := taskStatus(t, mentionTask); got != "running" {
				t.Fatalf("unrelated agent's task must survive issue → cancelled, got status %q", got)
			}
		})
	}
}

// TestUpdateIssueCancelStatusCancelsUnstartedTasks is STOE-3000's half of the
// same transition: the rows that never began are retired by the status write
// itself, with the reason recorded. Both the assignee's row and an unrelated
// agent's row on the card go — the card, not the agent, is what stopped owing the
// work.
func TestUpdateIssueCancelStatusCancelsUnstartedTasks(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}

	ownerAgent := createHandlerTestAgent(t, "CancelStatusCancelsUnstarted", []byte("[]"))
	mentionAgent := createHandlerTestAgent(t, "CancelStatusCancelsUnstartedMention", []byte("[]"))

	for i, status := range unstartedTaskStatuses {
		t.Run(status, func(t *testing.T) {
			issueID := insertAgentAssignedIssue(t, ownerAgent, 92160+i, "cancel-status-cancels-unstarted-"+status)
			ownerTask := insertIssueTaskWithStatus(t, ownerAgent, issueID, status)
			mentionTask := insertIssueTaskWithStatus(t, mentionAgent, issueID, "queued")

			w := httptest.NewRecorder()
			req := newRequest("PUT", "/api/issues/"+issueID, map[string]any{
				"status": "cancelled",
			})
			req = withURLParam(req, "id", issueID)
			testHandler.UpdateIssue(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("UpdateIssue cancel: expected 200, got %d: %s", w.Code, w.Body.String())
			}

			for name, taskID := range map[string]string{"assignee": ownerTask, "other agent": mentionTask} {
				if got := taskStatus(t, taskID); got != "cancelled" {
					t.Fatalf("%s's %s row on a cancelled card must be cancelled, got %q", name, status, got)
				}
				requireIssueClosedCancelEvidence(t, taskID)
			}
		})
	}
}

// requireIssueClosedCancelEvidence pins "recorded, never a silent delete": the row
// is still there, marked cancelled by the system, and names the transition that
// retired it in both failure_reason and its context stamp.
func requireIssueClosedCancelEvidence(t *testing.T, taskID string) {
	t.Helper()
	var reason, cancelledBy, contextJSON string
	err := testPool.QueryRow(context.Background(), `
		SELECT failure_reason, cancelled_by_type, COALESCE(context, '{}'::jsonb)::text
		FROM agent_task_queue WHERE id = $1`, taskID).Scan(&reason, &cancelledBy, &contextJSON)
	if err != nil {
		t.Fatalf("read cancel evidence: %v", err)
	}
	if reason != "issue_closed" {
		t.Fatalf("failure_reason = %q, want issue_closed", reason)
	}
	if cancelledBy != "system" {
		t.Fatalf("cancelled_by_type = %q, want system", cancelledBy)
	}
	var context map[string]any
	if err := json.Unmarshal([]byte(contextJSON), &context); err != nil {
		t.Fatalf("decode context: %v", err)
	}
	stamp, ok := context["stale_queued_cancel"].(map[string]any)
	if !ok {
		t.Fatalf("no stale_queued_cancel stamp in %v", context)
	}
	if stamp["reason"] != "issue_closed" || stamp["issue_status"] != "cancelled" {
		t.Fatalf("cancel evidence = %v, want issue_closed on a cancelled card", stamp)
	}
}

// TestBatchUpdateIssueCancelStatusDoesNotCancelActiveTasks is the batch-path
// mirror — BatchUpdateIssues shares the same no-cancel-on-cancelled behavior for
// runs that have begun. One issue per in-flight state is cancelled in a single
// batch call; every task must keep its original status.
func TestBatchUpdateIssueCancelStatusDoesNotCancelActiveTasks(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}

	ownerAgent := createHandlerTestAgent(t, "BatchCancelStatusNoCancelOwner", []byte("[]"))

	issueIDs := make([]string, 0, len(inFlightTaskStatuses))
	taskByStatus := make(map[string]string, len(inFlightTaskStatuses))
	for i, status := range inFlightTaskStatuses {
		issueID := insertAgentAssignedIssue(t, ownerAgent, 92140+i, "batch-cancel-status-no-cancel-"+status)
		taskByStatus[status] = insertIssueTaskWithStatus(t, ownerAgent, issueID, status)
		issueIDs = append(issueIDs, issueID)
	}

	w := httptest.NewRecorder()
	req := newRequest("POST", "/api/issues/batch-update", map[string]any{
		"issue_ids": issueIDs,
		"updates": map[string]any{
			"status": "cancelled",
		},
	})
	testHandler.BatchUpdateIssues(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("BatchUpdateIssues cancel: expected 200, got %d: %s", w.Code, w.Body.String())
	}

	for status, taskID := range taskByStatus {
		if got := taskStatus(t, taskID); got != status {
			t.Fatalf("%s task must survive batch issue → cancelled, got status %q", status, got)
		}
	}
}

// TestBatchUpdateIssueCancelStatusCancelsUnstartedTasks is the batch mirror of
// STOE-3000: the same rule applies when many cards are closed in one call.
func TestBatchUpdateIssueCancelStatusCancelsUnstartedTasks(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}

	ownerAgent := createHandlerTestAgent(t, "BatchCancelStatusCancelsUnstarted", []byte("[]"))

	issueIDs := make([]string, 0, len(unstartedTaskStatuses))
	taskByStatus := make(map[string]string, len(unstartedTaskStatuses))
	for i, status := range unstartedTaskStatuses {
		issueID := insertAgentAssignedIssue(t, ownerAgent, 92170+i, "batch-cancel-status-cancels-unstarted-"+status)
		taskByStatus[status] = insertIssueTaskWithStatus(t, ownerAgent, issueID, status)
		issueIDs = append(issueIDs, issueID)
	}

	w := httptest.NewRecorder()
	req := newRequest("POST", "/api/issues/batch-update", map[string]any{
		"issue_ids": issueIDs,
		"updates": map[string]any{
			"status": "cancelled",
		},
	})
	testHandler.BatchUpdateIssues(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("BatchUpdateIssues cancel: expected 200, got %d: %s", w.Code, w.Body.String())
	}

	for status, taskID := range taskByStatus {
		if got := taskStatus(t, taskID); got != "cancelled" {
			t.Fatalf("batch: %s task must be cancelled with the card, got %q", status, got)
		}
		requireIssueClosedCancelEvidence(t, taskID)
	}
}
