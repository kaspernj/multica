package handler

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func TestRampwayCompletionPersistence(t *testing.T) {
	ctx := context.Background()
	project := dbfx.Project(t, "Rampway completion project")
	runtime := dbfx.Runtime(t, "Rampway completion runtime")
	agent := dbfx.Agent(t, "Original delivery owner", runtime)
	issue := dbfx.Issue(t, "Scoped release", testutil.Cols{"project_id": project, "assignee_type": "agent", "assignee_id": agent})
	source := dbfx.Insert(t, "agent_task_queue", testutil.Cols{
		"issue_id": issue, "agent_id": agent, "runtime_id": runtime, "status": "completed", "started_at": testutil.Raw("now()"),
	})
	scope := rampwayCompletionScope{
		Project: "paper-plane", Stage: "production",
		WorkspaceID: parseUUID(testWorkspaceID), ProjectID: parseUUID(project),
		SigningSecret: strings.Repeat("s", 32), BindingToken: strings.Repeat("b", 32),
	}
	config, err := json.Marshal(map[string]rampwayCompletionScope{"backend": scope})
	if err != nil {
		t.Fatal(err)
	}
	scopeKey := scope.storageKey("backend")
	dbfx.Cleanup(t, "DELETE FROM rampway_completion_binding WHERE scope=$1", scopeKey)
	dbfx.Cleanup(t, "DELETE FROM rampway_completion_receipt WHERE scope=$1", scopeKey)
	dbfx.Cleanup(t, "DELETE FROM agent_task_queue WHERE issue_id=$1 AND id<>$2", issue, source)

	newRouter := func(configuration string) *chi.Mux {
		r := chi.NewRouter()
		testHandler.RegisterRampwayCompletionRoutes(r, configuration)
		return r
	}
	router := newRouter(string(config))
	revision := strings.Repeat("a", 40)
	endpoint := "/api/webhooks/rampway/backend"
	identity := func(run, rev string) rampwayRunIdentity {
		return rampwayRunIdentity{RunID: parseUUID(run), Project: scope.Project, Stage: scope.Stage, Revision: rev}
	}
	makeEvent := func(run, rev string) rampwayCompletionEvent {
		return rampwayCompletionEvent{rampwayRunIdentity: identity(run, rev),
			ID: parseUUID(uuid.NewString()), Event: "deployment.run.completed", Status: "succeeded", FinishedAtMS: 1}
	}
	send := func(r *chi.Mux, path string, input any, secret string) int {
		body, err := json.Marshal(input)
		if err != nil {
			t.Error(err)
			return 0
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		switch input := input.(type) {
		case rampwayCompletionEvent:
			id := uuidToString(input.ID)
			req.Header.Set("X-Rampway-Delivery", id)
			req.Header.Set("Idempotency-Key", id)
			if secret != "" {
				mac := hmac.New(sha256.New, []byte(secret))
				mac.Write(body)
				req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
			}
		case rampwayCompletionBinding:
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w.Code
	}
	assertStatus := func(status, want int) {
		t.Helper()
		if status != want {
			t.Fatalf("HTTP status = %d, want %d", status, want)
		}
	}
	count := func(query string, args ...any) int {
		t.Helper()
		var result int
		if err := testPool.QueryRow(ctx, query, args...).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	assertCounts := func(receipts, queued int) {
		t.Helper()
		if got := count("SELECT count(*) FROM rampway_completion_receipt WHERE scope=$1", scopeKey); got != receipts {
			t.Fatalf("receipts = %d, want %d", got, receipts)
		}
		if got := count("SELECT count(*) FROM agent_task_queue WHERE issue_id=$1 AND agent_id=$2 AND trigger_evidence_kind='rampway_completion'", issue, agent); got != queued {
			t.Fatalf("owner continuations = %d, want %d", got, queued)
		}
	}

	run := uuid.NewString()
	event := makeEvent(run, revision)
	binding := rampwayCompletionBinding{rampwayRunIdentity: event.rampwayRunIdentity, SourceTaskID: parseUUID(source)}
	assertStatus(send(newRouter(""), endpoint, event, scope.SigningSecret), http.StatusNotFound)
	assertStatus(send(router, "/api/webhooks/rampway/unknown", event, scope.SigningSecret), http.StatusNotFound)
	assertStatus(send(router, endpoint, event, ""), http.StatusUnauthorized)
	assertStatus(send(router, endpoint, event, "wrong"), http.StatusUnauthorized)
	assertStatus(send(router, endpoint+"/binding", binding, scope.SigningSecret), http.StatusUnauthorized)
	wrongStage := event
	wrongStage.Stage = "production-web"
	assertStatus(send(router, endpoint, wrongStage, scope.SigningSecret), http.StatusBadRequest)
	assertCounts(0, 0)

	// A receipt before the binding survives the request. A signed receipt from
	// the same mount but a different revision cannot satisfy the binding.
	assertStatus(send(router, endpoint, makeEvent(run, strings.Repeat("b", 40)), scope.SigningSecret), http.StatusNoContent)
	assertCounts(1, 0)
	assertStatus(send(router, endpoint, event, scope.SigningSecret), http.StatusNoContent)
	assertCounts(2, 0)
	bindingWrongSource := binding
	bindingWrongSource.SourceTaskID = parseUUID(uuid.NewString())
	assertStatus(send(router, endpoint+"/binding", bindingWrongSource, scope.BindingToken), http.StatusConflict)

	// Fail the transaction after the queue insert. Neither the binding nor the
	// enqueue can commit, while the receipt from the preceding request survives.
	if _, err := testPool.Exec(ctx, `ALTER TABLE rampway_completion_binding
		ADD CONSTRAINT rampway_test_injected_failure CHECK (continuation_task_id IS NULL)`); err != nil {
		t.Fatal(err)
	}
	dropFailure := func() {
		t.Helper()
		if _, err := testPool.Exec(ctx, "ALTER TABLE rampway_completion_binding DROP CONSTRAINT IF EXISTS rampway_test_injected_failure"); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(dropFailure)
	assertStatus(send(router, endpoint+"/binding", binding, scope.BindingToken), http.StatusServiceUnavailable)
	assertCounts(2, 0)
	if got := count("SELECT count(*) FROM rampway_completion_binding WHERE scope=$1", scopeKey); got != 0 {
		t.Fatalf("rolled-back bindings = %d, want zero", got)
	}
	dropFailure()

	// Recreate the HTTP router and race producer redelivery with dispatcher retry.
	router = newRouter(string(config))
	var wg sync.WaitGroup
	statuses := make(chan int, 8)
	for i := 0; i < cap(statuses); i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				statuses <- send(router, endpoint, event, scope.SigningSecret)
			} else {
				statuses <- send(router, endpoint+"/binding", binding, scope.BindingToken)
			}
		}(i)
	}
	wg.Wait()
	close(statuses)
	for status := range statuses {
		assertStatus(status, http.StatusNoContent)
	}
	assertCounts(2, 1)
	if got := count(`SELECT count(*) FROM rampway_completion_binding b JOIN agent_task_queue q
		ON q.id=b.continuation_task_id WHERE b.scope=$1 AND q.delegated_from_task_id=$2
		AND q.trigger_evidence_ref_id=$3`, scopeKey, source, event.ID); got != 1 {
		t.Fatalf("continuations referencing original task and matching receipt = %d, want one", got)
	}
	changed := event
	changed.Status = "failed"
	assertStatus(send(router, endpoint, changed, scope.SigningSecret), http.StatusConflict)
	assertCounts(2, 1)

	anotherRun := uuid.NewString()
	binding.rampwayRunIdentity = identity(anotherRun, revision)
	assertStatus(send(router, endpoint+"/binding", binding, scope.BindingToken), http.StatusNoContent)
	assertStatus(send(router, endpoint, makeEvent(anotherRun, strings.Repeat("b", 40)), scope.SigningSecret), http.StatusNoContent)
	assertCounts(3, 1)
	reviewer := dbfx.Agent(t, "Independent reviewer", runtime)
	if _, err := testPool.Exec(ctx, "UPDATE issue SET assignee_id=$2 WHERE id=$1", issue, reviewer); err != nil {
		t.Fatal(err)
	}
	assertStatus(send(router, endpoint+"/binding", binding, scope.BindingToken), http.StatusNoContent)
	nextEvent := makeEvent(anotherRun, revision)
	// The receipt and its continuation commit together. With the original
	// owner's queued slot occupied, the continuation waits on its own row.
	assertStatus(send(router, endpoint, nextEvent, scope.SigningSecret), http.StatusNoContent)
	assertCounts(4, 2)
	if got := count(`SELECT count(*) FROM rampway_completion_binding b JOIN agent_task_queue q
		ON q.id=b.continuation_task_id WHERE b.scope=$1 AND q.agent_id=$2
		AND q.delegated_from_task_id=$3 AND q.trigger_evidence_ref_id=$4 AND q.status='deferred'`,
		scopeKey, agent, source, nextEvent.ID); got != 1 {
		t.Fatalf("deferred continuations retaining the original owner, source task, and receipt = %d, want one", got)
	}
	if got := count(`SELECT count(*) FROM agent_task_queue
		WHERE issue_id=$1 AND agent_id=$2 AND status='queued'`, issue, agent); got != 1 {
		t.Fatalf("queued owner legs while the continuation waits = %d, want one", got)
	}
	assertStatus(send(router, endpoint, nextEvent, scope.SigningSecret), http.StatusNoContent)
	assertCounts(4, 2)
	if _, err := testPool.Exec(ctx, `UPDATE agent_task_queue SET status='completed'
		WHERE issue_id=$1 AND trigger_evidence_ref_id=$2 AND status='queued'`, issue, event.ID); err != nil {
		t.Fatal(err)
	}
	if err := testHandler.TaskService.PromoteDueDeferredTasksForRuntime(ctx, parseUUID(runtime)); err != nil {
		t.Fatal(err)
	}
	if got := count(`SELECT count(*) FROM rampway_completion_binding b JOIN agent_task_queue q
		ON q.id=b.continuation_task_id WHERE b.scope=$1 AND q.issue_id=$2
		AND q.agent_id=$3 AND q.trigger_evidence_ref_id=$4 AND q.status='queued'`,
		scopeKey, issue, agent, nextEvent.ID); got != 1 {
		t.Fatalf("queued continuations for the new receipt after promotion = %d, want one", got)
	}
	assertCounts(4, 2)
}
