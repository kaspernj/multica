package daemon

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"

	"github.com/multica-ai/multica/server/pkg/agent"
	"github.com/multica-ai/multica/server/pkg/taskfailure"
)

// runBudgetConfig is the optional per-agent runtime_config.run_budget block.
// Zero values disable that individual limit.
type runBudgetConfig struct {
	MaxTurns          *int64 `json:"max_turns,omitempty"`
	MaxToolCalls      *int64 `json:"max_tool_calls,omitempty"`
	MaxTokens         *int64 `json:"max_tokens,omitempty"`
	DeadlineSeconds   *int64 `json:"deadline_seconds,omitempty"`
	NoProgressSeconds *int64 `json:"no_progress_seconds,omitempty"`
}

func repositoryState(ctx context.Context, dir string) string {
	if strings.TrimSpace(dir) == "" {
		return ""
	}
	output, err := exec.CommandContext(ctx, "git", "-C", dir, "status", "--porcelain", "--untracked-files=normal").Output()
	if err != nil {
		return ""
	}
	return string(output)
}

func decodeRunBudget(raw json.RawMessage) runBudgetConfig {
	var envelope struct {
		RunBudget runBudgetConfig `json:"run_budget"`
	}
	if len(raw) != 0 {
		_ = json.Unmarshal(raw, &envelope)
	}
	return envelope.RunBudget
}

func requestedRunBudget(raw json.RawMessage, persisted *agent.RunBudget) *agent.RunBudget {
	if persisted != nil {
		copy := *persisted
		return &copy
	}
	config := decodeRunBudget(raw)
	budget := &agent.RunBudget{NoProgressSeconds: 1800}
	if config.MaxTurns != nil {
		budget.MaxTurns = max(*config.MaxTurns, 0)
	}
	if config.MaxToolCalls != nil {
		budget.MaxToolCalls = max(*config.MaxToolCalls, 0)
	}
	if config.MaxTokens != nil {
		budget.MaxTokens = max(*config.MaxTokens, 0)
	}
	if config.NoProgressSeconds != nil {
		budget.NoProgressSeconds = max(*config.NoProgressSeconds, 0)
	}
	if config.DeadlineSeconds != nil {
		budget.DeadlineSeconds = max(*config.DeadlineSeconds, 0)
	}
	return budget
}

func runBudgetForExecution(budget *agent.RunBudget) agent.RunBudget {
	if budget == nil {
		return agent.RunBudget{}
	}
	return *budget
}

func runBudgetMaxTurns(budget *agent.RunBudget) int {
	if budget == nil || budget.MaxTurns <= 0 {
		return 0
	}
	maxInt := int64(^uint(0) >> 1)
	if budget.MaxTurns > maxInt {
		return int(maxInt)
	}
	return int(budget.MaxTurns)
}

func budgetFailureResult(reason string, result agent.Result) agent.Result {
	lines := strings.Split(strings.TrimSpace(result.Output), "\n")
	if len(lines) > 20 {
		lines = lines[len(lines)-20:]
	}
	message := "run budget exceeded: " + reason
	if output := strings.TrimSpace(strings.Join(lines, "\n")); output != "" {
		message += "\n\nLast output:\n" + output
	}
	return agent.Result{
		Status:    "budget_exceeded",
		Error:     message,
		Output:    result.Output,
		SessionID: result.SessionID,
		Usage:     result.Usage,
	}
}

func appendLastOutputLines(previous, next string) string {
	lines := strings.Split(strings.TrimSpace(previous+"\n"+strings.TrimSpace(next)), "\n")
	if len(lines) > 20 {
		lines = lines[len(lines)-20:]
	}
	return strings.Join(lines, "\n")
}

func budgetReasonFromError(message string) string {
	const prefix = "run budget exceeded: "
	if !strings.HasPrefix(message, prefix) {
		return ""
	}
	reason := strings.TrimSpace(strings.SplitN(strings.TrimPrefix(message, prefix), "\n", 2)[0])
	switch reason {
	case "turns_exhausted", "tool_calls_exhausted", "tokens_exhausted", "no_progress", "deadline_exceeded":
		return reason
	default:
		return ""
	}
}

func budgetTaskFailureReason(reason string) taskfailure.Reason {
	switch reason {
	case string(taskfailure.ReasonTurnsExhausted):
		return taskfailure.ReasonTurnsExhausted
	case string(taskfailure.ReasonToolCallsExhausted):
		return taskfailure.ReasonToolCallsExhausted
	case string(taskfailure.ReasonTokensExhausted):
		return taskfailure.ReasonTokensExhausted
	case string(taskfailure.ReasonDeadlineExceeded):
		return taskfailure.ReasonDeadlineExceeded
	default:
		return taskfailure.ReasonNoProgress
	}
}
