package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/attribution"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

var (
	ciBranch   = regexp.MustCompile(`(?i)^(?:agent/(?:[\w.-]+/)?|feat/|fix/|refactor/|docs/|chore/|test/|ci/)([a-z]{2,20})-([1-9]\d*)-([\w.-]+)$`)
	ciOtherKey = regexp.MustCompile(`(?i)(?:^|[-_])[a-z]{2,20}-[1-9]\d*(?:-|$)`)
	ciRepo     = regexp.MustCompile(`^[\w.-]+/[\w.-]+$`)
	ciSHA      = regexp.MustCompile(`^[a-f0-9]{40}$`)
	ciPR       = regexp.MustCompile(`https://(?:github\.com/[\w.-]+/[\w.-]+/pull/|forgejo\.diestoeckels\.de/[\w.-]+/[\w.-]+/pulls/)[1-9]\d*\b`)
	ciCommit   = regexp.MustCompile(`\b[a-f0-9]{10,40}\b`)
	ciUUID     = regexp.MustCompile(`(?i)\b[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\b`)
)

type ciCompletion struct {
	number     int32
	prefix     string
	EventName  string
	BuildGroup struct {
		ID, BranchName, Status                  string
		PullRequestNumber, CompletionGeneration int
		Superseded                              *bool
		CompletedAt                             time.Time
	}
	Project     struct{ RepositoryName string }
	Head        struct{ CommitSHA string }
	PullRequest struct {
		Number  int
		HeadSHA string
	}
}

func parseFailedCompletion(payload []byte) (ciCompletion, bool) {
	var envelope struct {
		Event        string
		EventPayload ciCompletion
	}
	if json.Unmarshal(payload, &envelope) != nil ||
		(envelope.Event != "github.build_group.completed" && envelope.Event != "build_group.completed") {
		return ciCompletion{}, false
	}
	c := envelope.EventPayload
	g := c.BuildGroup
	parts := ciBranch.FindStringSubmatch(g.BranchName)
	if c.EventName != "build_group.completed" || g.Status != "failed" || g.CompletedAt.IsZero() ||
		g.Superseded == nil || *g.Superseded || g.CompletionGeneration < 1 ||
		g.PullRequestNumber < 1 || g.PullRequestNumber != c.PullRequest.Number ||
		!ciRepo.MatchString(c.Project.RepositoryName) || !ciSHA.MatchString(c.Head.CommitSHA) ||
		c.Head.CommitSHA != c.PullRequest.HeadSHA || parts == nil || ciOtherKey.MatchString(parts[3]) {
		return ciCompletion{}, false
	}
	id, err := util.ParseUUID(g.ID)
	if err != nil || !id.Valid || util.UUIDToString(id) != g.ID {
		return ciCompletion{}, false
	}
	number, err := strconv.ParseInt(parts[2], 10, 32)
	c.prefix, c.number = strings.ToUpper(parts[1]), int32(number)
	return c, err == nil
}

// The branch locates a candidate, never the recipient. Require a publication
// from a completed task by the current owner on this very issue. TensorBuzz
// can report a GitHub URL for a Forgejo project, so use the published URL.
func (c ciCompletion) published(issue db.Issue, note db.Comment, run db.AgentTaskQueue) bool {
	if issue.Number != c.number || !issue.AssigneeType.Valid || issue.AssigneeType.String != "agent" ||
		!issue.AssigneeID.Valid || issue.AssigneeID != note.AuthorID || note.AuthorType != "agent" ||
		note.DeletedAt.Valid || !note.SourceTaskID.Valid || note.SourceTaskID != run.ID ||
		run.AgentID != issue.AssigneeID || run.Status != "completed" ||
		run.IssueID != issue.ID || note.IssueID != issue.ID {
		return false
	}
	refs := ciPR.FindAllString(note.Content, -1)
	repo, pr := c.Project.RepositoryName, strconv.Itoa(c.PullRequest.Number)
	if len(refs) != 1 || !(strings.EqualFold(refs[0], "https://github.com/"+repo+"/pull/"+pr) ||
		strings.EqualFold(refs[0], "https://forgejo.diestoeckels.de/"+repo+"/pulls/"+pr)) {
		return false
	}
	// A reviewer mention or group link contains a 12-hex UUID suffix.
	commits := ciCommit.FindAllString(ciUUID.ReplaceAllString(note.Content, " "), -1)
	for _, sha := range commits {
		if !strings.HasPrefix(c.Head.CommitSHA, sha) ||
			(sha != c.Head.CommitSHA && !strings.Contains(note.Content, "`"+c.BuildGroup.BranchName+"`")) {
			return false
		}
	}
	return len(commits) > 0
}

func (c ciCompletion) summary() string {
	return fmt.Sprintf("TensorBuzz %s generation %d: %s#%d @ %s", c.BuildGroup.ID,
		c.BuildGroup.CompletionGeneration, c.Project.RepositoryName, c.PullRequest.Number, c.Head.CommitSHA)
}

// A direct handoff is an ordinary issue task, not a run_only coordinator
// prompt running under a different identity. Settle the dispatch receipt and
// insert the task in the same transaction. The issue lock serializes separate
// deliveries for a generation; the existing webhook run lock covers reclaim.
func (s *AutopilotService) dispatchCICompletion(ctx context.Context, ap db.Autopilot, run *db.AutopilotRun) (bool, error) {
	if !run.WebhookDeliveryID.Valid || run.Source != "webhook" || ap.AssigneeType != "agent" {
		return false, nil
	}
	c, ok := parseFailedCompletion(run.TriggerPayload)
	if !ok {
		return false, nil
	}
	trigger, err := s.Queries.GetAutopilotTriggerForAutopilot(ctx, db.GetAutopilotTriggerForAutopilotParams{
		ID: run.TriggerID, AutopilotID: ap.ID, WorkspaceID: ap.WorkspaceID,
	})
	if err != nil {
		return false, err
	}
	if !trigger.Enabled || trigger.Kind != "webhook" ||
		trigger.Label.String != "tensorbuzz-build-group-completed" {
		return false, nil
	}
	tx, err := s.TxStarter.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	q := s.Queries.WithTx(tx)
	if err = q.LockIssueDuplicateKey(ctx, util.UUIDToString(run.ID)); err != nil {
		return false, err
	}
	current, err := q.GetAutopilotRun(ctx, run.ID)
	if err != nil {
		return false, err
	}
	if isAutopilotRunComplete(current) {
		*run = current
		return true, nil
	}
	ws, err := q.GetWorkspace(ctx, ap.WorkspaceID)
	if err != nil {
		return false, err
	}
	if !strings.EqualFold(ws.IssuePrefix, c.prefix) {
		return false, nil
	}
	issue, err := q.GetIssueByNumber(ctx, db.GetIssueByNumberParams{WorkspaceID: ws.ID, Number: c.number})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	issue, err = q.LockIssueForDescriptionUpdate(ctx, db.LockIssueForDescriptionUpdateParams{ID: issue.ID, WorkspaceID: ws.ID})
	if err != nil {
		return false, err
	}
	if issue.TriageState.Valid || issue.DuplicateOfIssueID.Valid || !issue.ProjectID.Valid ||
		(issue.Status != "in_progress" && issue.Status != "in_review") || issue.AssigneeID == ap.AssigneeID ||
		issue.AssigneeType.String != "agent" || !issue.AssigneeID.Valid {
		return false, nil
	}
	project, err := q.GetProjectInWorkspace(ctx, db.GetProjectInWorkspaceParams{ID: issue.ProjectID, WorkspaceID: ws.ID})
	if err != nil {
		return false, err
	}
	if project.ArchivedAt.Valid {
		return false, nil
	}
	agent, err := q.GetAgent(ctx, issue.AssigneeID)
	if err != nil {
		return false, err
	}
	attr := triggerOwnerAttribution(ctx, q, trigger.ID, ws.ID, ap.ID, attribution.EvidenceAutopilotRun, run.ID)
	if !attr.UserID.Valid || agent.WorkspaceID != ws.ID || agent.OwnerID != attr.UserID ||
		!CanMemberInvokeAgent(ctx, q, agent, attr.UserID, ws.ID) {
		return false, nil
	}
	if err = guardRunProjectsAccess(ctx, q, ws.ID, agent, attr.UserID, agent.OwnerID, ap.ProjectID, issue.ProjectID); err != nil {
		if errors.Is(err, ErrProjectAccessDenied) {
			return false, nil
		}
		return false, err
	}
	lookup := s.runtimeLookup()
	lookup.Queries = q
	ready, err := AgentReadiness(ctx, lookup, agent)
	if err != nil {
		return false, err
	}
	if !ready.Ready() && ready.Availability != AgentWaitable {
		return false, nil
	}
	tasks, err := q.ListTasksByIssue(ctx, issue.ID)
	if err != nil {
		return false, err
	}
	task, busy := c.priorDelivery(issue, tasks)
	newTask := !task.ID.Valid
	if newTask {
		if busy {
			return false, nil
		}
		notes, err := q.ListCommentsForIssue(ctx, db.ListCommentsForIssueParams{IssueID: issue.ID, WorkspaceID: ws.ID, Limit: 100})
		if err != nil {
			return false, err
		}
		if !c.ownerPublished(issue, notes, tasks) {
			return false, nil
		}
		overlay := s.TaskSvc.buildRuntimeMCPOverlay(ctx, attr.UserID, agent)
		task, err = q.CreateAgentTask(ctx, c.ownerTask(issue, agent, attr, overlay))
		if err != nil {
			return false, err
		}
	}
	if _, err = q.UpdateAutopilotRunRunning(ctx, db.UpdateAutopilotRunRunningParams{ID: run.ID, TaskID: task.ID}); err != nil {
		return false, err
	}
	result, err := json.Marshal(map[string]string{"handoff": "ci_owner", "task_id": util.UUIDToString(task.ID)})
	if err != nil {
		return false, err
	}
	receipt, err := (&AutopilotService{Queries: q}).completeAutopilotRun(ctx, autopilotRunCompletion{ID: run.ID, Result: result})
	if err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	*run = receipt
	if newTask {
		s.TaskSvc.NotifyTaskEnqueued(ctx, task)
	}
	return true, nil
}

func (c ciCompletion) ownerTask(issue db.Issue, agent db.Agent, attr attribution.Result, overlay runtimeMCPOverlayData) db.CreateAgentTaskParams {
	source, _, kind, ref := attributionCreateParams(attr)
	note := c.summary() + `. Failure notification only.
Verify the current assignee, original publication, canonical PR and full SHA, latest TensorBuzz group, generation and all lanes before acting.
Stop on mismatch, supersession, holds or equivalent work. Within existing issue permissions, inspect failed logs, fix outstanding causes together and verify a completion route on the new head.
Preserve independent review and merge restrictions. No new merge, release or deployment authority.`
	return db.CreateAgentTaskParams{
		ID: dbid.NewV7(), IssueID: issue.ID, AgentID: agent.ID, RuntimeID: agent.RuntimeID, Priority: priorityToInt(issue.Priority),
		OriginatorUserID: attr.UserID, AccountableUserID: attr.AccountableUserID, OriginatorSource: source, RuleVersionID: attr.RuleVersionID,
		TriggerEvidenceKind: kind, TriggerEvidenceRefID: ref, RuntimeMcpOverlay: overlay.Overlay, RuntimeConnectedApps: overlay.ConnectedApps,
		TriggerSummary: pgtype.Text{Valid: true, String: c.summary()}, HeadSha: headShaText(c.Head.CommitSHA),
		HandoffNote: pgtype.Text{Valid: true, String: note},
	}
}

// Do not dispatch a second task for a replay, even after the coder exits.
// Unrelated live work needs coordination, not a second concurrent repair.
func (c ciCompletion) priorDelivery(issue db.Issue, tasks []db.AgentTaskQueue) (db.AgentTaskQueue, bool) {
	busy := false
	for _, prior := range tasks {
		if prior.IssueID != issue.ID {
			continue
		}
		if prior.AgentID == issue.AssigneeID && prior.TriggerEvidenceKind.String == string(attribution.EvidenceAutopilotRun) && prior.TriggerSummary.String == c.summary() {
			return prior, false
		}
		switch prior.Status {
		case "queued", "running", "deferred", "dispatched", "waiting_local_directory":
			busy = true
		}
	}
	return db.AgentTaskQueue{}, busy
}

func (c ciCompletion) ownerPublished(issue db.Issue, notes []db.Comment, tasks []db.AgentTaskQueue) bool {
	for i := len(notes) - 1; i >= 0; i-- {
		note := notes[i]
		if note.AuthorID != issue.AssigneeID || note.DeletedAt.Valid || !ciPR.MatchString(note.Content) {
			continue
		}
		for _, t := range tasks {
			if t.ID == note.SourceTaskID {
				return c.published(issue, note, t)
			}
		}
		return false
	}
	return false
}
