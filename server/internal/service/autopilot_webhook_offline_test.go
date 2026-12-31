package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// STOE-4230 acceptance: a durable run_only webhook delivery whose assignee
// runtime is merely offline (AgentWaitable) must be retained — the run stays
// non-terminal, the worker hands the work to the task queue, and the queued
// task becomes claimable exactly once when the runtime returns. Before this
// change the admission gate recorded a terminal `skipped` run with a null
// task_id and the event was lost forever (measured 2026-12-30: 50 completion
// keys for 44 build groups). These tests are the persisted RED→GREEN proof:
// the retention assertions fail against the pre-fix producer.

// runTaskRow is the slice of the task queue row these tests assert on.
type runTaskRow struct {
	id        pgtype.UUID
	agentID   pgtype.UUID
	runtimeID pgtype.UUID
	status    string
}

// webhookOfflineFixture is one run_only webhook delivery against an offline
// assignee runtime, wired through the real service surface.
type webhookOfflineFixture struct {
	pool       *pgxpool.Pool
	fx         *testutil.Fixture
	svc        *AutopilotService
	autopilot  db.Autopilot
	triggerID  pgtype.UUID
	deliveryID pgtype.UUID
	agentID    pgtype.UUID
	runtimeID  pgtype.UUID
	payload    []byte
}

func seedWebhookOfflineFixture(t *testing.T, name string) webhookOfflineFixture {
	t.Helper()
	ctx := context.Background()
	pool := sharedTestPool(t)
	q := db.New(pool)

	fx := testutil.New(pool, "", "")
	suffix := time.Now().UnixNano()
	fx.UserID = fx.User(t, name, fmt.Sprintf("%s-%d@example.test", name, suffix))
	fx.WorkspaceID = fx.Workspace(t, name, fmt.Sprintf("%s-%d", name, suffix))
	fx.Member(t, fx.WorkspaceID, fx.UserID, "owner")

	// An offline runtime with a stale heartbeat: merely offline, nothing broken.
	runtimeID := fx.Runtime(t, name+" runtime", testutil.Cols{
		"status":       "offline",
		"last_seen_at": testutil.Raw("now() - interval '1 hour'"),
	})
	agentID := fx.Agent(t, name+" agent", runtimeID)
	autopilotID := fx.Insert(t, "autopilot", testutil.Cols{
		"workspace_id":    fx.WorkspaceID,
		"title":           name + " autopilot",
		"assignee_id":     agentID,
		"status":          "active",
		"execution_mode":  "run_only",
		"created_by_type": "member",
		"created_by_id":   fx.UserID,
	})
	triggerID := fx.Insert(t, "autopilot_trigger", testutil.Cols{
		"autopilot_id":    autopilotID,
		"kind":            "webhook",
		"enabled":         true,
		"provider":        "generic",
		"webhook_token":   fmt.Sprintf("awt_%s_%d", name, suffix),
		"created_by_type": "member",
		"created_by_id":   fx.UserID,
	})
	payload := []byte(`{"event":"build_group.completed","eventPayload":{"group_id":"` + name + `","generation":1}}`)
	deliveryID := fx.Insert(t, "webhook_delivery", testutil.Cols{
		"workspace_id":     fx.WorkspaceID,
		"autopilot_id":     autopilotID,
		"trigger_id":       triggerID,
		"provider":         "generic",
		"event":            "build_group.completed",
		"status":           "queued",
		"selected_headers": testutil.Raw("'{}'::jsonb"),
		"raw_body":         payload,
	})

	autopilot, err := q.GetAutopilot(ctx, util.MustParseUUID(autopilotID))
	if err != nil {
		t.Fatalf("load autopilot: %v", err)
	}
	svc := &AutopilotService{
		Queries: q,
		Bus:     events.New(),
		TaskSvc: &TaskService{Queries: q, Bus: events.New()},
	}
	return webhookOfflineFixture{
		pool:       pool,
		fx:         fx,
		svc:        svc,
		autopilot:  autopilot,
		triggerID:  util.MustParseUUID(triggerID),
		deliveryID: util.MustParseUUID(deliveryID),
		agentID:    util.MustParseUUID(agentID),
		runtimeID:  util.MustParseUUID(runtimeID),
		payload:    payload,
	}
}

func (f webhookOfflineFixture) admit(t *testing.T) db.AutopilotRun {
	t.Helper()
	run, err := f.svc.AdmitAutopilotWebhookDelivery(context.Background(), f.autopilot, f.triggerID, f.payload, f.deliveryID)
	if err != nil {
		t.Fatalf("admit webhook delivery: %v", err)
	}
	return *run
}

func (f webhookOfflineFixture) dispatch(t *testing.T) db.AutopilotRun {
	t.Helper()
	run, err := f.svc.DispatchAutopilotForWebhookDelivery(context.Background(), f.autopilot, f.triggerID, f.payload, f.deliveryID)
	if err != nil {
		t.Fatalf("dispatch webhook delivery: %v", err)
	}
	return *run
}

func (f webhookOfflineFixture) tasksForRun(t *testing.T, runID pgtype.UUID) []runTaskRow {
	t.Helper()
	rows, err := f.pool.Query(context.Background(),
		`SELECT id, agent_id, runtime_id, status FROM agent_task_queue WHERE autopilot_run_id = $1 ORDER BY created_at, id`,
		runID)
	if err != nil {
		t.Fatalf("list run tasks: %v", err)
	}
	defer rows.Close()
	var tasks []runTaskRow
	for rows.Next() {
		var task runTaskRow
		if err := rows.Scan(&task.id, &task.agentID, &task.runtimeID, &task.status); err != nil {
			t.Fatalf("scan task: %v", err)
		}
		tasks = append(tasks, task)
	}
	return tasks
}

func (f webhookOfflineFixture) runtimeOnline(t *testing.T) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(),
		`UPDATE agent_runtime SET status = 'online', last_seen_at = now() WHERE id = $1`, f.runtimeID); err != nil {
		t.Fatalf("flip runtime online: %v", err)
	}
}

func (f webhookOfflineFixture) runtimeOffline(t *testing.T) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(),
		`UPDATE agent_runtime SET status = 'offline', last_seen_at = now() - interval '1 hour' WHERE id = $1`, f.runtimeID); err != nil {
		t.Fatalf("flip runtime offline: %v", err)
	}
}

func (f webhookOfflineFixture) claim(t *testing.T, runtimeID pgtype.UUID) (db.AgentTaskQueue, error) {
	t.Helper()
	return f.svc.Queries.ClaimAgentTask(context.Background(), db.ClaimAgentTaskParams{
		PrepareLeaseSecs: 60,
		AgentID:          f.agentID,
		RuntimeID:        runtimeID,
		RuntimeStaleSecs: 600,
	})
}

// TestWebhookRunOnlyOfflineRuntimeRetainedAndRunsOnReconnect is the core
// RED→GREEN: admission retains the run (no terminal skip), the worker queues
// the task for the offline runtime, and the runtime's return makes it
// executable exactly once.
func TestWebhookRunOnlyOfflineRuntimeRetainedAndRunsOnReconnect(t *testing.T) {
	ctx := context.Background()
	fx := seedWebhookOfflineFixture(t, "wh-offline-core")

	// RED assertion: the pre-fix producer recorded a terminal `skipped` run
	// here with task_id NULL — the event was lost. The retained run must be
	// non-terminal and keep its delivery anchor and payload.
	admitted := fx.admit(t)
	if admitted.Status == "skipped" {
		t.Fatalf("run was permanently skipped for a merely-offline runtime (reason %q); STOE-4230 requires retention",
			admitted.FailureReason.String)
	}
	if admitted.Status != "running" {
		t.Fatalf("admitted run status = %q, want running", admitted.Status)
	}
	if !admitted.WebhookDeliveryID.Valid || admitted.WebhookDeliveryID != fx.deliveryID {
		t.Fatalf("admitted run lost its delivery anchor: %+v", admitted.WebhookDeliveryID)
	}
	if len(admitted.TriggerPayload) == 0 {
		t.Fatal("admitted run lost the original payload")
	}

	dispatched := fx.dispatch(t)
	if dispatched.Status == "skipped" {
		t.Fatalf("worker dispatch skipped the retained run (reason %q)", dispatched.FailureReason.String)
	}
	tasks := fx.tasksForRun(t, dispatched.ID)
	if len(tasks) != 1 {
		t.Fatalf("task count = %d, want exactly 1 queued task", len(tasks))
	}
	if tasks[0].status != "queued" {
		t.Fatalf("task status while runtime offline = %q, want queued", tasks[0].status)
	}
	if tasks[0].runtimeID != fx.runtimeID {
		t.Fatalf("task runtime = %s, want the offline runtime %s",
			util.UUIDToString(tasks[0].runtimeID), util.UUIDToString(fx.runtimeID))
	}
	if util.UUIDToString(dispatched.TaskID) != util.UUIDToString(tasks[0].id) {
		t.Fatalf("run.task_id = %s, want task %s", util.UUIDToString(dispatched.TaskID), util.UUIDToString(tasks[0].id))
	}

	// While offline the task is not claimable — the wait is real, not a busy loop.
	if _, err := fx.claim(t, fx.runtimeID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("claim while offline: err = %v, want ErrNoRows", err)
	}

	// The runtime returns. The queued task becomes executable — once.
	fx.runtimeOnline(t)
	claimed, err := fx.claim(t, fx.runtimeID)
	if err != nil {
		t.Fatalf("claim after reconnect: %v", err)
	}
	if claimed.ID != tasks[0].id {
		t.Fatalf("claimed %s, want the retained task %s", util.UUIDToString(claimed.ID), util.UUIDToString(tasks[0].id))
	}
	if claimed.Status != "dispatched" {
		t.Fatalf("claimed status = %q, want dispatched", claimed.Status)
	}
	if _, err := fx.claim(t, fx.runtimeID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("second claim must find nothing, err = %v", err)
	}

	// The run settles from the task outcome like any run_only run.
	if _, err := fx.pool.Exec(ctx, `UPDATE agent_task_queue SET status = 'completed', completed_at = now() WHERE id = $1`, tasks[0].id); err != nil {
		t.Fatalf("complete task: %v", err)
	}
	settled, err := fx.svc.Queries.GetAgentTask(ctx, tasks[0].id)
	if err != nil {
		t.Fatalf("reload settled task: %v", err)
	}
	fx.svc.SyncRunFromTask(ctx, settled)
	run, err := fx.svc.Queries.GetAutopilotRun(ctx, dispatched.ID)
	if err != nil {
		t.Fatalf("reload run: %v", err)
	}
	if run.Status != "completed" {
		t.Fatalf("run status after task completion = %q, want completed", run.Status)
	}
}

// TestWebhookRunOnlyDuplicateDeliverySingleRunSingleTask covers duplicate
// delivery: the same durable delivery re-admitted and re-dispatched (ingress
// retry, worker reclaim) must never produce a second run or a second task.
func TestWebhookRunOnlyDuplicateDeliverySingleRunSingleTask(t *testing.T) {
	fx := seedWebhookOfflineFixture(t, "wh-offline-dup")

	first := fx.admit(t)
	second := fx.admit(t)
	if first.ID != second.ID {
		t.Fatalf("duplicate admission created a second run: %s vs %s", first.ID, second.ID)
	}

	fx.dispatch(t)
	fx.dispatch(t)
	tasks := fx.tasksForRun(t, first.ID)
	if len(tasks) != 1 {
		t.Fatalf("duplicate dispatch created %d tasks, want exactly 1", len(tasks))
	}

	// A re-admission after the run exists still reuses the same run.
	third := fx.admit(t)
	if third.ID != first.ID {
		t.Fatalf("re-admission created a second run: %s vs %s", third.ID, first.ID)
	}
}

// TestWebhookRunOnlyRepeatedReconnectClaimsExactlyOnce covers a flapping
// runtime: offline → online → offline → online. The queued task survives the
// flaps un-duplicated and is claimed exactly once, on a healthy runtime.
func TestWebhookRunOnlyRepeatedReconnectClaimsExactlyOnce(t *testing.T) {
	fx := seedWebhookOfflineFixture(t, "wh-offline-flap")

	fx.admit(t)
	dispatched := fx.dispatch(t)
	tasks := fx.tasksForRun(t, dispatched.ID)
	if len(tasks) != 1 {
		t.Fatalf("task count = %d, want 1", len(tasks))
	}

	// A first return, then a second outage: the task must survive both.
	fx.runtimeOnline(t)
	fx.runtimeOffline(t)

	// Offline again: not claimable.
	if _, err := fx.claim(t, fx.runtimeID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("claim while offline: err = %v, want ErrNoRows", err)
	}
	// Still exactly one task row for the run after all the flapping.
	if got := len(fx.tasksForRun(t, dispatched.ID)); got != 1 {
		t.Fatalf("task count after flapping = %d, want 1", got)
	}
	// Back online for good: claimed once, then nothing.
	fx.runtimeOnline(t)
	claimed, err := fx.claim(t, fx.runtimeID)
	if err != nil {
		t.Fatalf("claim after final reconnect: %v", err)
	}
	if claimed.ID != tasks[0].id {
		t.Fatalf("claimed %s, want %s", util.UUIDToString(claimed.ID), util.UUIDToString(tasks[0].id))
	}
	if _, err := fx.claim(t, fx.runtimeID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("second claim must find nothing, err = %v", err)
	}
}

// TestWebhookRunOnlyNonWaitableTargetsStillSkip pins the preserved half of the
// contract: every genuinely non-waitable verdict still records a terminal
// skip and queues nothing. Only AgentWaitable runtimes are retained.
func TestWebhookRunOnlyNonWaitableTargetsStillSkip(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, fx webhookOfflineFixture)
	}{
		{
			name: "unusable runtime refuses to execute",
			mutate: func(t *testing.T, fx webhookOfflineFixture) {
				fx.pool.Exec(t.Context(), `UPDATE agent_runtime SET metadata = '{"offline_reason":{"code":"not_executable","detail":"cli cannot execute"}}'::jsonb WHERE id = $1`, fx.runtimeID)
			},
		},
		{
			name: "missing runtime profile without an install in flight",
			mutate: func(t *testing.T, fx webhookOfflineFixture) {
				fx.pool.Exec(t.Context(), `UPDATE agent_runtime SET metadata = '{"offline_reason":{"code":"dsh_profile","detail":"profile missing"}}'::jsonb WHERE id = $1`, fx.runtimeID)
			},
		},
		{
			name: "archived agent",
			mutate: func(t *testing.T, fx webhookOfflineFixture) {
				fx.pool.Exec(t.Context(), `UPDATE agent SET archived_at = now() WHERE id = $1`, fx.agentID)
			},
		},
		{
			name: "agent deleted",
			mutate: func(t *testing.T, fx webhookOfflineFixture) {
				fx.pool.Exec(t.Context(), `DELETE FROM agent WHERE id = $1`, fx.agentID)
			},
		},
		{
			name: "no runtime bound",
			mutate: func(t *testing.T, fx webhookOfflineFixture) {
				fx.pool.Exec(t.Context(), `UPDATE agent SET runtime_id = NULL WHERE id = $1`, fx.agentID)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := seedWebhookOfflineFixture(t, "wh-offline-skip")
			tc.mutate(t, fx)

			run := fx.admit(t)
			if run.Status != "skipped" {
				t.Fatalf("run status = %q, want skipped for a non-waitable target", run.Status)
			}
			dispatched := fx.dispatch(t)
			if dispatched.Status != "skipped" {
				t.Fatalf("worker dispatch moved the run to %q, want skipped", dispatched.Status)
			}
			if got := len(fx.tasksForRun(t, dispatched.ID)); got != 0 {
				t.Fatalf("non-waitable skip queued %d tasks, want 0", got)
			}
		})
	}
}

// TestWebhookRunOnlyManualPathStillSkipsOfflineRuntime pins that the retention
// is scoped to the durable webhook producer: manual run_only dispatch keeps
// failing closed on an offline runtime (MUL-1899's pile-up guard).
func TestWebhookRunOnlyManualPathStillSkipsOfflineRuntime(t *testing.T) {
	ctx := context.Background()
	fx := seedWebhookOfflineFixture(t, "wh-offline-manual")

	// queueOfflineWork=false (the manual/schedule flag) still skips a merely
	// offline runtime; queueOfflineWork=true (webhook admission) retains it.
	if _, _, skip := fx.svc.shouldSkipDispatch(ctx, fx.autopilot, pgtype.UUID{}, fx.triggerID, false); !skip {
		t.Fatal("manual/schedule admission must still skip an offline run_only runtime")
	}
	if _, _, skip := fx.svc.shouldSkipDispatch(ctx, fx.autopilot, pgtype.UUID{}, fx.triggerID, true); skip {
		t.Fatal("webhook admission must retain a merely-offline run_only runtime")
	}

	// End to end: a manual "run now" by the agent owner against the offline
	// runtime records the legacy skipped run and queues nothing.
	actor := util.MustParseUUID(fx.fx.UserID)
	run, _, err := fx.svc.DispatchAutopilotManualWithKey(ctx, fx.autopilot, fx.triggerID, fx.payload, actor, "manual-scope-key")
	if err != nil {
		t.Fatalf("manual dispatch: %v", err)
	}
	if run.Status != "skipped" {
		t.Fatalf("manual dispatch run status = %q, want skipped (MUL-1899 preserved)", run.Status)
	}
	if run.WebhookDeliveryID.Valid {
		t.Fatal("manual run must not carry a webhook delivery anchor")
	}
	var taskCount int
	if err := fx.pool.QueryRow(ctx, `SELECT count(*) FROM agent_task_queue WHERE autopilot_run_id = $1`, run.ID).Scan(&taskCount); err != nil {
		t.Fatalf("count tasks: %v", err)
	}
	if taskCount != 0 {
		t.Fatalf("manual skip queued %d tasks, want 0", taskCount)
	}
}

// TestWebhookRunOnlyTargetChangedBetweenAdmissionAndDispatch covers the
// admission-vs-dispatch window: a target disabled (archived) after admission
// must not queue work, and a task already queued against a rebound runtime is
// not claimable on the stale binding.
func TestWebhookRunOnlyTargetChangedBetweenAdmissionAndDispatch(t *testing.T) {
	t.Run("archived after admission queues nothing", func(t *testing.T) {
		fx := seedWebhookOfflineFixture(t, "wh-offline-archived")
		fx.admit(t)
		fx.pool.Exec(t.Context(), `UPDATE agent SET archived_at = now() WHERE id = $1`, fx.agentID)

		dispatched := fx.dispatch(t)
		if dispatched.Status != "skipped" {
			t.Fatalf("run status = %q, want skipped after the agent was archived", dispatched.Status)
		}
		if got := len(fx.tasksForRun(t, dispatched.ID)); got != 0 {
			t.Fatalf("archived target queued %d tasks, want 0", got)
		}
	})

	t.Run("rebound runtime fences the queued task", func(t *testing.T) {
		fx := seedWebhookOfflineFixture(t, "wh-offline-rebind")
		fx.admit(t)
		dispatched := fx.dispatch(t)
		tasks := fx.tasksForRun(t, dispatched.ID)
		if len(tasks) != 1 {
			t.Fatalf("task count = %d, want 1", len(tasks))
		}

		// The agent is rebound to a different runtime after the task queued.
		newRuntimeID := util.MustParseUUID(fx.fx.Runtime(t, "wh-offline-rebind new runtime"))
		fx.pool.Exec(t.Context(), `UPDATE agent SET runtime_id = $1 WHERE id = $2`, newRuntimeID, fx.agentID)

		// The old runtime comes back: the stale task is NOT claimable on it.
		fx.runtimeOnline(t)
		if _, err := fx.claim(t, fx.runtimeID); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("stale task must not be claimable after rebind, err = %v", err)
		}
		// Nor is it claimable on the new binding (the row still points at the
		// old runtime); it stays inert until the queue's staleness sweeper
		// settles it.
		claimed, err := fx.claim(t, newRuntimeID)
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("task must not be claimable on the new runtime, claimed=%+v err=%v", claimed, err)
		}
	})
}

// TestWebhookRunOnlyCompletedRunNotRedispatched covers the already-completed
// safety: once the run's task has completed and settled the run, a reclaimed
// delivery must return the completed run without creating a second task.
func TestWebhookRunOnlyCompletedRunNotRedispatched(t *testing.T) {
	ctx := context.Background()
	fx := seedWebhookOfflineFixture(t, "wh-offline-completed")

	fx.admit(t)
	dispatched := fx.dispatch(t)
	tasks := fx.tasksForRun(t, dispatched.ID)
	if len(tasks) != 1 {
		t.Fatalf("task count = %d, want 1", len(tasks))
	}
	fx.runtimeOnline(t)
	claimed, err := fx.claim(t, fx.runtimeID)
	if err != nil {
		t.Fatalf("claim after reconnect: %v", err)
	}
	if _, err := fx.pool.Exec(ctx, `UPDATE agent_task_queue SET status = 'completed', completed_at = now() WHERE id = $1`, claimed.ID); err != nil {
		t.Fatalf("complete task: %v", err)
	}
	settled, err := fx.svc.Queries.GetAgentTask(ctx, claimed.ID)
	if err != nil {
		t.Fatalf("reload settled task: %v", err)
	}
	fx.svc.SyncRunFromTask(ctx, settled)

	// The delivery is reclaimed and re-dispatched: the completed run comes
	// back unchanged, with no new task.
	again := fx.dispatch(t)
	if again.ID != dispatched.ID {
		t.Fatalf("re-dispatch created run %s, want the completed run %s", again.ID, dispatched.ID)
	}
	if again.Status != "completed" {
		t.Fatalf("re-dispatched run status = %q, want completed", again.Status)
	}
	if got := len(fx.tasksForRun(t, dispatched.ID)); got != 1 {
		t.Fatalf("re-dispatch changed task count to %d, want 1", got)
	}
}

// TestWebhookRunOnlyDistinctDeliveriesRetainedIndependently covers logical
// delivery identity: distinct events (build-group generations 1 and 3 in the
// measured loss) are distinct deliveries and must each keep their own run and
// task — retention must not conflate them, and completing one must not touch
// the other.
func TestWebhookRunOnlyDistinctDeliveriesRetainedIndependently(t *testing.T) {
	ctx := context.Background()
	fx := seedWebhookOfflineFixture(t, "wh-offline-gens")

	// A second, distinct delivery for the same autopilot (generation 3).
	payload2 := []byte(`{"event":"build_group.completed","eventPayload":{"group_id":"wh-offline-gens","generation":3}}`)
	delivery2 := util.MustParseUUID(fx.fx.Insert(t, "webhook_delivery", testutil.Cols{
		"workspace_id":     fx.autopilot.WorkspaceID,
		"autopilot_id":     fx.autopilot.ID,
		"trigger_id":       fx.triggerID,
		"provider":         "generic",
		"event":            "build_group.completed",
		"status":           "queued",
		"selected_headers": testutil.Raw("'{}'::jsonb"),
		"raw_body":         payload2,
	}))

	run1, err := fx.svc.AdmitAutopilotWebhookDelivery(ctx, fx.autopilot, fx.triggerID, fx.payload, fx.deliveryID)
	if err != nil {
		t.Fatalf("admit delivery 1: %v", err)
	}
	run2, err := fx.svc.AdmitAutopilotWebhookDelivery(ctx, fx.autopilot, fx.triggerID, payload2, delivery2)
	if err != nil {
		t.Fatalf("admit delivery 2: %v", err)
	}
	if run1.ID == run2.ID {
		t.Fatal("distinct deliveries must not share one run")
	}
	if run1.Status == "skipped" || run2.Status == "skipped" {
		t.Fatalf("distinct deliveries were skipped: %q / %q", run1.Status, run2.Status)
	}

	dispatched1, err := fx.svc.DispatchAutopilotForWebhookDelivery(ctx, fx.autopilot, fx.triggerID, fx.payload, fx.deliveryID)
	if err != nil {
		t.Fatalf("dispatch delivery 1: %v", err)
	}
	dispatched2, err := fx.svc.DispatchAutopilotForWebhookDelivery(ctx, fx.autopilot, fx.triggerID, payload2, delivery2)
	if err != nil {
		t.Fatalf("dispatch delivery 2: %v", err)
	}
	if len(fx.tasksForRun(t, dispatched1.ID)) != 1 || len(fx.tasksForRun(t, dispatched2.ID)) != 1 {
		t.Fatal("each retained delivery must own exactly one queued task")
	}

	// Completing generation 1's task settles only its own run.
	fx.runtimeOnline(t)
	claimed, err := fx.claim(t, fx.runtimeID)
	if err != nil {
		t.Fatalf("claim after reconnect: %v", err)
	}
	if _, err := fx.pool.Exec(ctx, `UPDATE agent_task_queue SET status = 'completed', completed_at = now() WHERE id = $1`, claimed.ID); err != nil {
		t.Fatalf("complete task: %v", err)
	}
	settled, err := fx.svc.Queries.GetAgentTask(ctx, claimed.ID)
	if err != nil {
		t.Fatalf("reload settled task: %v", err)
	}
	fx.svc.SyncRunFromTask(ctx, settled)
	run1After, err := fx.svc.Queries.GetAutopilotRun(ctx, dispatched1.ID)
	if err != nil {
		t.Fatalf("reload run 1: %v", err)
	}
	run2After, err := fx.svc.Queries.GetAutopilotRun(ctx, dispatched2.ID)
	if err != nil {
		t.Fatalf("reload run 2: %v", err)
	}
	if run1After.Status != "completed" {
		t.Fatalf("run 1 status = %q, want completed", run1After.Status)
	}
	if run2After.Status != "running" {
		t.Fatalf("run 2 status = %q, want still running (independent)", run2After.Status)
	}
	if got := len(fx.tasksForRun(t, dispatched2.ID)); got != 1 {
		t.Fatalf("run 2 task count = %d, want 1", got)
	}
}
