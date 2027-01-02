package service

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/attribution"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

const failedCompletion = `{"event":"github.build_group.completed","eventPayload":{
 "eventName":"build_group.completed",
 "buildGroup":{"branchName":"feat/team-4253-typed-graphs","id":"9f3953dc-bd5b-4cb4-aa90-ba3e13946b73",
 "pullRequestNumber":8078,"completionGeneration":1,"status":"failed","superseded":false,"completedAt":"2027-01-01T22:52:23Z"},
 "project":{"repositoryName":"org/repo"},
 "head":{"commitSha":"e0f5e1875b7c1d628fe1a0161350d6ff02cf0695"},
 "pullRequest":{"number":8078,"headSha":"e0f5e1875b7c1d628fe1a0161350d6ff02cf0695"}}}`

func TestCICompletionOwnerDispatch(t *testing.T) {
	f := seedWebhookOfflineFixture(t, "ci-owner")
	f.svc.TxStarter = f.pool
	f.payload = []byte(failedCompletion)
	f.fx.Exec(t, "UPDATE workspace SET issue_prefix='TEAM' WHERE id=$1", f.fx.WorkspaceID)
	f.fx.Exec(t, "UPDATE autopilot_trigger SET label='tensorbuzz-build-group-completed' WHERE id=$1", f.triggerID)
	runtime := f.fx.Runtime(t, "coder")
	owner := f.fx.Agent(t, "publisher", runtime)
	issue := f.fx.Issue(t, "typed graphs", testutil.Cols{"number": 4253, "project_id": f.fx.Project(t, "app"), "status": "in_review", "assignee_type": "agent", "assignee_id": owner})
	task := f.fx.Task(t, owner, testutil.Cols{"issue_id": issue, "runtime_id": runtime, "status": "completed", "completed_at": testutil.Raw("now()")})
	f.fx.Comment(t, issue, "PR: https://github.com/org/repo/pull/8078 — head `e0f5e1875b` on `feat/team-4253-typed-graphs`", testutil.Cols{"author_type": "agent", "author_id": owner, "source_task_id": task})
	first := f.dispatch(t)
	if first.Status != "completed" || !first.TaskID.Valid || len(f.tasksForRun(t, first.ID)) != 0 {
		t.Fatal("expected a direct receipt without any coordinator task")
	}
	if again := f.dispatch(t); again.TaskID != first.TaskID {
		t.Fatal("delivery replay changed task")
	}
	f.deliveryID = util.MustParseUUID(f.fx.Insert(t, "webhook_delivery", testutil.Cols{
		"workspace_id": f.fx.WorkspaceID, "autopilot_id": f.autopilot.ID, "trigger_id": f.triggerID,
		"provider": "generic", "event": "build_group.completed", "status": "queued", "selected_headers": testutil.Raw("'{}'::jsonb"), "raw_body": f.payload,
	}))
	if again := f.dispatch(t); again.TaskID != first.TaskID {
		t.Fatal("second delivery for the same generation created duplicate work")
	}
	active, err := f.svc.Queries.ListActiveTasksByIssue(context.Background(), util.MustParseUUID(issue))
	if err != nil || len(active) != 1 || active[0].ID != first.TaskID || active[0].AgentID != util.MustParseUUID(owner) || active[0].TriggerEvidenceRefID != first.ID || !active[0].HandoffNote.Valid {
		t.Fatalf("missing attributed owner run: %v", err)
	}
}

func TestCICompletionOwner(t *testing.T) {
	event, ok := parseFailedCompletion([]byte(failedCompletion))
	if !ok || event.number != 4253 || event.prefix != "TEAM" {
		t.Fatal("expected a direct issue candidate from the exact failed group")
	}
	for _, change := range [][2]string{
		{"failed", "success"}, {"failed", "running"}, {"false", "true"}, {`"superseded":false,`, ""},
		{"feat/team-4253-typed-graphs", "feat/unrelated"}, {"typed-graphs", "team-4254"},
		{"e0f5e1875b", "abcd123456"}, {"8078", "42"}, {"build_group.completed\",", "build_group.advisory\","},
	} {
		if _, ok := parseFailedCompletion([]byte(strings.Replace(failedCompletion, change[0], change[1], 1))); ok {
			t.Errorf("accepted incompatible event: %v", change)
		}
	}
	owner, issueID, task := dbid.NewV7(), dbid.NewV7(), dbid.NewV7()
	issue := db.Issue{ID: issueID, Number: 4253, Status: "in_review", AssigneeID: owner, AssigneeType: pgtype.Text{String: "agent", Valid: true}}
	note := db.Comment{IssueID: issueID, AuthorID: owner, AuthorType: "agent", SourceTaskID: task,
		Content: "PR: https://github.com/org/repo/pull/8078 — head `e0f5e1875b` on `feat/team-4253-typed-graphs`"}
	run := db.AgentTaskQueue{ID: task, IssueID: issueID, AgentID: owner, Status: "completed"}
	origin, webhookRun := dbid.NewV7(), dbid.NewV7()
	params := event.ownerTask(issue, db.Agent{ID: owner}, attribution.TriggerOwner(origin, attribution.EvidenceAutopilotRun, webhookRun), runtimeMCPOverlayData{})
	if params.AgentID != owner || params.IssueID != issueID || params.TriggerEvidenceRefID != webhookRun ||
		params.OriginatorUserID != origin || params.HeadSha.String != event.Head.CommitSHA || !strings.Contains(params.HandoffNote.String, event.BuildGroup.ID) {
		t.Fatal("wrong owner, attribution or failure evidence")
	}
	if !event.published(issue, note, run) {
		t.Fatal("owner publication after an independent review should route directly")
	}
	note.Content += " reviewer [Reviewer](mention://agent/11111111-2222-4333-8444-555555555555)"
	reviewer := note
	reviewer.AuthorID = dbid.NewV7()
	if !event.ownerPublished(issue, []db.Comment{note, reviewer}, []db.AgentTaskQueue{run}) {
		t.Fatal("reviewer displaced owner")
	}
	newHead := note
	newHead.Content = strings.Replace(note.Content, "e0f5e1875b", "ffff111122", 1)
	if event.ownerPublished(issue, []db.Comment{note, newHead}, []db.AgentTaskQueue{run}) {
		t.Fatal("stale publication")
	}
	noteWithTwoHeads := note
	noteWithTwoHeads.Content += " vs 1234567890abcdef"
	if event.published(issue, noteWithTwoHeads, run) {
		t.Fatal("ambiguous head")
	}
	for _, status := range []string{"queued", "dispatched", "running", "deferred", "waiting_local_directory"} {
		live := run
		live.Status = status
		if _, busy := event.priorDelivery(issue, []db.AgentTaskQueue{live}); !busy {
			t.Errorf("ignored %s task", status)
		}
	}
	receipt := run
	receipt.TriggerEvidenceKind = pgtype.Text{String: string(attribution.EvidenceAutopilotRun), Valid: true}
	receipt.TriggerSummary = pgtype.Text{String: event.summary(), Valid: true}
	if existing, _ := event.priorDelivery(issue, []db.AgentTaskQueue{receipt}); existing.ID != receipt.ID {
		t.Fatal("lost prior dispatch")
	}
	next := event
	next.BuildGroup.CompletionGeneration++
	if existing, busy := next.priorDelivery(issue, []db.AgentTaskQueue{receipt}); existing.ID.Valid || busy {
		t.Fatal("prior generation suppressed new failure")
	}
	for _, text := range []string{"", strings.Replace(note.Content, "8078", "80780", 1), strings.Replace(note.Content, "org/", "other/", 1),
		strings.Replace(note.Content, "e0f5e1875b", "e0f5e1875bff", 1), note.Content + " https://github.com/org/repo/pull/12"} {
		other := note
		other.Content = text
		if event.published(issue, other, run) {
			t.Errorf("accepted ambiguous or unrelated publication %s", text)
		}
	}
	issue.AssigneeID = dbid.NewV7()
	if event.published(issue, note, run) {
		t.Fatal("rerouted a former owner's work")
	}
}
