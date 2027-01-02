package handler

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

func TestCommentThreadQueuesMergeAndExecuteIndependently(t *testing.T) {
	ctx := context.Background()
	runtimeID := dbfx.Runtime(t, "thread queue runtime")
	agentID := dbfx.Agent(t, "thread queue agent", runtimeID)
	issueID := dbfx.Issue(t, "thread queue issue", testutil.Cols{"assignee_type": "agent", "assignee_id": agentID})
	rootA := dbfx.Comment(t, issueID, "thread A")
	rootB := dbfx.Comment(t, issueID, "thread B")
	replyB := dbfx.Comment(t, issueID, "B supplement", testutil.Cols{"parent_id": rootB})
	replyA := dbfx.Comment(t, issueID, "A supplement", testutil.Cols{"parent_id": rootA})
	nestedA := dbfx.Comment(t, issueID, "A nested supplement", testutil.Cols{"parent_id": replyA})
	t.Cleanup(func() { dbfx.Exec(t, "DELETE FROM agent_task_queue WHERE issue_id = $1", issueID) })
	issue, err := testHandler.Queries.GetIssue(ctx, parseUUID(issueID))
	if err != nil {
		t.Fatal(err)
	}
	agent, err := testHandler.Queries.GetAgent(ctx, parseUUID(agentID))
	if err != nil {
		t.Fatal(err)
	}
	enqueue := func(commentID string, pending bool, want DispatchStatus) {
		t.Helper()
		result := testHandler.enqueueCommentAgentTriggers(ctx, issue, parseUUID(commentID),
			[]commentAgentTrigger{{Agent: agent, Source: commentTriggerSourceMentionAgent, AlreadyPending: pending}})
		if result[agentID].status != want {
			t.Fatalf("enqueue %s: got %+v, want %s", commentID, result[agentID], want)
		}
	}
	enqueue(rootA, false, DispatchQueued)
	// A stale pending hint must not fold B into A. B keeps its own deferred leg.
	enqueue(rootB, true, DispatchDeferred)
	enqueue(replyB, false, DispatchCoalesced)
	enqueue(replyA, true, DispatchCoalesced)
	enqueue(nestedA, true, DispatchCoalesced)
	tasks, err := testHandler.Queries.ListTasksByIssue(ctx, parseUUID(issueID))
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 {
		t.Fatalf("got %d runs, want one per thread", len(tasks))
	}
	var a, b db.AgentTaskQueue
	for _, task := range tasks {
		switch uuidToString(task.CommentThreadID) {
		case rootA:
			a = task
		case rootB:
			b = task
		default:
			t.Fatalf("wrong thread scope: %s", uuidToString(task.CommentThreadID))
		}
	}
	if uuidToString(a.TriggerCommentID) != nestedA || len(a.CoalescedCommentIds) != 2 || uuidToString(b.TriggerCommentID) != replyB || len(b.CoalescedCommentIds) != 1 ||
		uuidToString(b.CoalescedCommentIds[0]) != rootB {
		t.Fatalf("wrong input batches: A=%+v B=%+v", a.TriggerCommentID, b.CoalescedCommentIds)
	}
	claim := db.ClaimAgentTaskParams{AgentID: parseUUID(agentID), RuntimeID: parseUUID(runtimeID), PrepareLeaseSecs: 60, RuntimeStaleSecs: 120}
	claimed, err := testHandler.Queries.ClaimAgentTask(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	if claimed.ID != a.ID {
		t.Fatal("oldest thread should execute first")
	}
	if _, err := testHandler.Queries.ClaimAgentTask(ctx, claim); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("another thread ran concurrently on the same issue: %v", err)
	}
	// A new instruction after execution starts belongs to a successor run.
	dbfx.Exec(t, "UPDATE agent_task_queue SET status='running', started_at=now(), delivered_comment_ids=ARRAY[$2::uuid,$3::uuid,$4::uuid] WHERE id=$1", uuidToString(a.ID), rootA, replyA, nestedA)
	followupA := dbfx.Comment(t, issueID, "A follow-up", testutil.Cols{"parent_id": rootA})
	enqueue(followupA, false, DispatchQueued)
	dbfx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", uuidToString(a.ID))
	completed, err := testHandler.Queries.GetAgentTask(ctx, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	testHandler.reconcileCommentsOnCompletion(ctx, &completed)
	tasks, err = testHandler.Queries.ListTasksByIssue(ctx, parseUUID(issueID))
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 3 {
		t.Fatalf("completion duplicated another thread: got %d tasks", len(tasks))
	}
	// A row-specific rerun replaces only A's pending successor.
	rerun, err := testHandler.TaskService.RerunIssue(ctx, issue.ID, a.ID, pgtype.UUID{}, parseUUID(testUserID), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := testHandler.Queries.GetAgentTask(ctx, b.ID)
	if err != nil || other.Status != "deferred" {
		t.Fatalf("rerun disturbed thread B: %s / %v", other.Status, err)
	}
	if rerun.CommentThreadID != a.CommentThreadID {
		t.Fatal("rerun lost thread scope")
	}
	if _, err := testHandler.TaskService.CancelTask(ctx, rerun.ID); err != nil {
		t.Fatal(err)
	}
	other, err = testHandler.Queries.GetAgentTask(ctx, b.ID)
	if err != nil || other.Status != "deferred" {
		t.Fatalf("stop disturbed thread B: %s / %v", other.Status, err)
	}
	promoted, err := testHandler.Queries.PromoteDueDeferredTasksForRuntime(ctx, db.PromoteDueDeferredTasksForRuntimeParams{
		RuntimeID: parseUUID(runtimeID), RuntimeStaleSecs: 120,
	})
	if err != nil || len(promoted) != 1 || promoted[0].ID != b.ID {
		t.Fatalf("promote B after slot opens: %v / %v", promoted, err)
	}
	claimed, err = testHandler.Queries.ClaimAgentTask(ctx, claim)
	if err != nil || claimed.ID != b.ID || uuidToString(claimed.TriggerCommentID) != replyB ||
		uuidToString(claimed.CommentThreadID) != rootB || len(claimed.CoalescedCommentIds) != 1 ||
		uuidToString(claimed.CoalescedCommentIds[0]) != rootB {
		t.Fatalf("B did not retain its own input at claim: %+v / %v", claimed, err)
	}
}

// Clients place a queued run under the newest comment it answers. Folding a
// reply into that run leaves its status alone, so only task:coalesced moves the
// run's block under the reply on open issue pages.
func TestCommentFoldedIntoQueuedRunBroadcastsCoalesced(t *testing.T) {
	ctx := context.Background()
	runtimeID := dbfx.Runtime(t, "coalesced broadcast runtime")
	agentID := dbfx.Agent(t, "coalesced broadcast agent", runtimeID)
	issueID := dbfx.Issue(t, "coalesced broadcast issue", testutil.Cols{"assignee_type": "agent", "assignee_id": agentID})
	root := dbfx.Comment(t, issueID, "release flow is incomplete")
	reply := dbfx.Comment(t, issueID, "so is the issue pipeline", testutil.Cols{"parent_id": root})
	t.Cleanup(func() { dbfx.Exec(t, "DELETE FROM agent_task_queue WHERE issue_id = $1", issueID) })
	issue, err := testHandler.Queries.GetIssue(ctx, parseUUID(issueID))
	if err != nil {
		t.Fatal(err)
	}
	agent, err := testHandler.Queries.GetAgent(ctx, parseUUID(agentID))
	if err != nil {
		t.Fatal(err)
	}
	coalesced := make(chan events.Event, 4)
	testHandler.Bus.Subscribe(protocol.EventTaskCoalesced, func(e events.Event) {
		if payload, ok := e.Payload.(map[string]any); ok && payload["issue_id"] == issueID {
			coalesced <- e
		}
	})
	enqueue := func(commentID string, pending bool, want DispatchStatus) {
		t.Helper()
		result := testHandler.enqueueCommentAgentTriggers(ctx, issue, parseUUID(commentID),
			[]commentAgentTrigger{{Agent: agent, Source: commentTriggerSourceIssueAssignee, AlreadyPending: pending}})
		if result[agentID].status != want {
			t.Fatalf("enqueue %s: got %+v, want %s", commentID, result[agentID], want)
		}
	}

	enqueue(root, false, DispatchQueued)
	if len(coalesced) != 0 {
		t.Fatal("a new run must not be announced as coalesced")
	}
	enqueue(reply, true, DispatchCoalesced)

	tasks, err := testHandler.Queries.ListTasksByIssue(ctx, parseUUID(issueID))
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || uuidToString(tasks[0].TriggerCommentID) != reply {
		t.Fatalf("reply did not fold into the queued run: %+v", tasks)
	}
	if len(coalesced) != 1 {
		t.Fatalf("got %d task:coalesced events, want 1", len(coalesced))
	}
	event := <-coalesced
	payload := event.Payload.(map[string]any)
	if event.WorkspaceID != uuidToString(issue.WorkspaceID) || payload["task_id"] != uuidToString(tasks[0].ID) || payload["status"] != "queued" {
		t.Fatalf("wrong task:coalesced event: workspace=%s payload=%+v", event.WorkspaceID, payload)
	}
}

func TestDeferredCommentThreadsPromoteIndependently(t *testing.T) {
	ctx := context.Background()
	runtimeID := dbfx.Runtime(t, "thread promotion runtime")
	agentID := dbfx.Agent(t, "thread promotion agent", runtimeID)
	issueID := dbfx.Issue(t, "thread promotion issue")
	rootA := dbfx.Comment(t, issueID, "A")
	rootB := dbfx.Comment(t, issueID, "B")
	create := func(root string) string {
		return dbfx.Task(t, agentID, testutil.Cols{"runtime_id": runtimeID, "issue_id": issueID, "trigger_comment_id": root, "status": "deferred", "fire_at": testutil.Raw("now()-interval '1 minute'")})
	}
	a, b := create(rootA), create(rootB)
	anotherA := create(rootA)
	params := db.PromoteDueDeferredTasksForRuntimeParams{RuntimeID: parseUUID(runtimeID), RuntimeStaleSecs: 120}
	promote := func(wantID string) {
		t.Helper()
		promoted, err := testHandler.Queries.PromoteDueDeferredTasksForRuntime(ctx, params)
		if err != nil || len(promoted) != 1 || uuidToString(promoted[0].ID) != wantID {
			t.Fatalf("promote %s: got %v / %v", wantID, promoted, err)
		}
		promoted, err = testHandler.Queries.PromoteDueDeferredTasksForRuntime(ctx, params)
		if err != nil || len(promoted) != 0 {
			t.Fatalf("occupied queued slot accepted another task: %v / %v", promoted, err)
		}
	}
	claimAndFinish := func(wantID, wantRoot string) {
		t.Helper()
		row, err := testHandler.Queries.ClaimAgentTask(ctx, db.ClaimAgentTaskParams{
			AgentID: parseUUID(agentID), RuntimeID: parseUUID(runtimeID), PrepareLeaseSecs: 60, RuntimeStaleSecs: 120,
		})
		if err != nil || uuidToString(row.ID) != wantID || uuidToString(row.TriggerCommentID) != wantRoot ||
			uuidToString(row.CommentThreadID) != wantRoot {
			t.Fatalf("claim %s with thread %s: got %+v / %v", wantID, wantRoot, row, err)
		}
		dbfx.Exec(t, "UPDATE agent_task_queue SET status='completed', completed_at=now() WHERE id=$1", wantID)
	}
	assertDeferred := func(id string) {
		t.Helper()
		row, err := testHandler.Queries.GetAgentTask(ctx, parseUUID(id))
		if err != nil || row.Status != "deferred" {
			t.Fatalf("task %s must stay deferred: %s / %v", id, row.Status, err)
		}
	}
	promote(a)
	assertDeferred(b)
	assertDeferred(anotherA)
	claimAndFinish(a, rootA)
	promote(b)
	assertDeferred(anotherA)
	claimAndFinish(b, rootB)
	promote(anotherA)
	claimAndFinish(anotherA, rootA)
}
