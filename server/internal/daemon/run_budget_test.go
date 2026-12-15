package daemon

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/pkg/agent"
)

func TestRunBudgetEnforcement(t *testing.T) {
	config := json.RawMessage(`{"run_budget":{"max_turns":3,"max_tool_calls":4,"max_tokens":500,"deadline_seconds":3600,"no_progress_seconds":1800}}`)
	limits := decodeRunBudget(config)
	if limits.MaxTurns == nil || *limits.MaxTurns != 3 || limits.MaxToolCalls == nil || *limits.MaxToolCalls != 4 ||
		limits.MaxTokens == nil || *limits.MaxTokens != 500 || limits.DeadlineSeconds == nil || *limits.DeadlineSeconds != 3600 ||
		limits.NoProgressSeconds == nil || *limits.NoProgressSeconds != 1800 {
		t.Fatalf("decoded per-agent run budget = %+v", limits)
	}
	if got := requestedRunBudget(nil, nil); got == nil || got.NoProgressSeconds != 1800 || got.MaxTurns != 0 || got.DeadlineSeconds != 0 {
		t.Fatalf("undeclared budget defaults = %+v, want 30-minute no-progress and other limits disabled", got)
	}
}

type budgetSpinningBackend struct{}

func (budgetSpinningBackend) Execute(ctx context.Context, _ string, _ agent.ExecOptions) (*agent.Session, error) {
	messages := make(chan agent.Message)
	results := make(chan agent.Result, 1)
	go func() {
		messages <- agent.Message{Type: agent.MessageToolUse, Tool: "read_file"}
		<-ctx.Done()
		close(messages)
		results <- agent.Result{Status: "aborted", Error: ctx.Err().Error()}
	}()
	return &agent.Session{Messages: messages, Result: results}, nil
}

type budgetBackendFunc func(context.Context, string, agent.ExecOptions) (*agent.Session, error)

func (f budgetBackendFunc) Execute(ctx context.Context, prompt string, opts agent.ExecOptions) (*agent.Session, error) {
	return f(ctx, prompt, opts)
}

func completedBudgetSession(messages ...agent.Message) *agent.Session {
	messageCh := make(chan agent.Message, len(messages))
	for _, message := range messages {
		messageCh <- message
	}
	close(messageCh)
	resultCh := make(chan agent.Result, 1)
	resultCh <- agent.Result{Status: "completed", Output: "done"}
	return &agent.Session{Messages: messageCh, Result: resultCh}
}

func TestExecuteAndDrainBudgetReasonsAndTimelyCompletion(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(server.Close)
	d := &Daemon{client: NewClient(server.URL), logger: slog.Default()}
	cases := []struct {
		name    string
		budget  agent.RunBudget
		backend budgetBackendFunc
		want    string
	}{
		{
			name: "turns exhausted", budget: agent.RunBudget{MaxTurns: 2}, want: "turns_exhausted",
			backend: func(_ context.Context, _ string, _ agent.ExecOptions) (*agent.Session, error) {
				return completedBudgetSession(agent.Message{Type: agent.MessageTurnComplete}, agent.Message{Type: agent.MessageTurnComplete}), nil
			},
		},
		{
			name: "tool calls exhausted", budget: agent.RunBudget{MaxToolCalls: 2}, want: "tool_calls_exhausted",
			backend: func(_ context.Context, _ string, _ agent.ExecOptions) (*agent.Session, error) {
				return completedBudgetSession(agent.Message{Type: agent.MessageToolUse}, agent.Message{Type: agent.MessageToolUse}), nil
			},
		},
		{
			name: "tokens exhausted", budget: agent.RunBudget{MaxTokens: 10}, want: "tokens_exhausted",
			backend: func(_ context.Context, _ string, opts agent.ExecOptions) (*agent.Session, error) {
				opts.OnUsage(map[string]agent.TokenUsage{"model": {InputTokens: 10}})
				return completedBudgetSession(), nil
			},
		},
		{
			name: "deadline exceeded", budget: agent.RunBudget{DeadlineAt: timePtr(time.Now().Add(-time.Second))}, want: "deadline_exceeded",
			backend: func(ctx context.Context, _ string, _ agent.ExecOptions) (*agent.Session, error) {
				<-ctx.Done()
				return completedBudgetSession(), nil
			},
		},
		{
			name: "timely completion", budget: agent.RunBudget{MaxTurns: 2, MaxToolCalls: 3, MaxTokens: 100}, want: "",
			backend: func(_ context.Context, _ string, opts agent.ExecOptions) (*agent.Session, error) {
				opts.OnUsage(map[string]agent.TokenUsage{"model": {InputTokens: 10}})
				return completedBudgetSession(agent.Message{Type: agent.MessageText, Content: "working"}, agent.Message{Type: agent.MessageTurnComplete}), nil
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result, _, err := d.executeAndDrain(context.Background(), tc.backend, "budget case", agent.ExecOptions{RunBudget: tc.budget}, slog.Default(), "task-budget-case", "", new(atomic.Int32))
			if err != nil {
				t.Fatalf("executeAndDrain: %v", err)
			}
			if tc.want == "" {
				if result.Status != "completed" {
					t.Fatalf("timely result = %+v, want completed", result)
				}
				return
			}
			if result.Status != "budget_exceeded" || budgetReasonFromError(result.Error) != tc.want {
				t.Fatalf("result = %+v, want explicit %s budget failure", result, tc.want)
			}
		})
	}
}

func timePtr(value time.Time) *time.Time { return &value }

func TestExecuteAndDrainStopsToolActiveNoProgress(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(server.Close)
	d := &Daemon{client: NewClient(server.URL), logger: slog.Default()}
	result, _, err := d.executeAndDrain(context.Background(), budgetSpinningBackend{}, "spin", agent.ExecOptions{
		Cwd: t.TempDir(), RunBudget: agent.RunBudget{NoProgressSeconds: 1},
	}, slog.Default(), "task-budget-spin", "", new(atomic.Int32))
	if err != nil {
		t.Fatalf("executeAndDrain: %v", err)
	}
	if result.Status != "budget_exceeded" || budgetReasonFromError(result.Error) != "no_progress" {
		t.Fatalf("result = %+v, want explicit no_progress budget failure", result)
	}
}

func TestRunBudgetDeadlineSurvivesTaskWireRoundTrip(t *testing.T) {
	t.Parallel()
	const saved = `{"run_budget":{"max_turns":8,"max_tool_calls":20,"max_tokens":9000,"no_progress_seconds":1800,"deadline_seconds":3600,"deadline_at":"2026-12-14T11:00:00Z"}}`
	var restarted Task
	if err := json.Unmarshal([]byte(saved), &restarted); err != nil {
		t.Fatalf("decode recovered claim: %v", err)
	}
	if restarted.RunBudget == nil || restarted.RunBudget.DeadlineAt == nil {
		t.Fatalf("recovered run budget = %+v, want saved deadline", restarted.RunBudget)
	}
	want := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	if !restarted.RunBudget.DeadlineAt.Equal(want) {
		t.Fatalf("recovered deadline = %s, want %s", restarted.RunBudget.DeadlineAt, want)
	}
	if got := requestedRunBudget(nil, restarted.RunBudget).DeadlineAt; got == nil || !got.Equal(want) {
		t.Fatalf("restart start request deadline = %v, want %s", got, want)
	}
}
