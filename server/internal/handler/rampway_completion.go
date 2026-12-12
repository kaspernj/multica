package handler

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

var (
	rampwaySlug             = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	rampwayRevision         = regexp.MustCompile(`^[0-9a-f]{40}$`)
	errRampwayConflict      = errors.New("conflicting Rampway completion association")
	errRampwayWorkspaceGone = errors.New("Rampway completion workspace unavailable")
)

type rampwayCompletionScope struct {
	Project       string      `json:"project"`
	Stage         string      `json:"stage"`
	WorkspaceID   pgtype.UUID `json:"workspaceId"`
	ProjectID     pgtype.UUID `json:"projectId"`
	SigningSecret string      `json:"signingSecret"`
	BindingToken  string      `json:"bindingToken"`
}

type rampwayRunIdentity struct {
	RunID    pgtype.UUID `json:"runId"`
	Project  string      `json:"project"`
	Stage    string      `json:"stage"`
	Revision string      `json:"revision"`
}

type rampwayCompletionEvent struct {
	rampwayRunIdentity
	ID           pgtype.UUID `json:"id"`
	Event        string      `json:"event"`
	Status       string      `json:"status"`
	FinishedAtMS int64       `json:"finishedAtMs"`
}

type rampwayCompletionBinding struct {
	rampwayRunIdentity
	SourceTaskID pgtype.UUID `json:"sourceTaskId"`
}

func (s rampwayCompletionScope) storageKey(name string) string {
	return strings.Join([]string{name, util.UUIDToString(s.WorkspaceID), util.UUIDToString(s.ProjectID), s.Project, s.Stage}, ":")
}

func (s rampwayCompletionScope) matches(run rampwayRunIdentity) bool {
	return run.RunID.Valid && s.Project == run.Project && s.Stage == run.Stage && rampwayRevision.MatchString(run.Revision)
}

// RegisterRampwayCompletionRoutes wires the private dispatcher and the signed
// producer. Empty or invalid configuration leaves both routes disabled.
func (h *Handler) RegisterRampwayCompletionRoutes(r chi.Router, configuration string) {
	if strings.TrimSpace(configuration) == "" {
		return
	}
	var scopes map[string]rampwayCompletionScope
	if err := json.Unmarshal([]byte(configuration), &scopes); err != nil || len(scopes) == 0 {
		slog.Error("invalid MULTICA_RAMPWAY_COMPLETION_SCOPES")
		return
	}

	credentials := make(map[string]bool)
	for name, scope := range scopes {
		if !rampwaySlug.MatchString(name) || !rampwaySlug.MatchString(scope.Project) ||
			!rampwaySlug.MatchString(scope.Stage) || !scope.WorkspaceID.Valid || !scope.ProjectID.Valid ||
			len(scope.SigningSecret) < 32 || len(scope.BindingToken) < 32 ||
			scope.SigningSecret == scope.BindingToken || credentials[scope.SigningSecret] || credentials[scope.BindingToken] {
			slog.Error("invalid Rampway completion scope configuration")
			return
		}
		credentials[scope.SigningSecret] = true
		credentials[scope.BindingToken] = true
	}
	r.Post("/api/webhooks/rampway/{scope}", h.rampwayCompletionEndpoint(scopes, false))
	r.Post("/api/webhooks/rampway/{scope}/binding", h.rampwayCompletionEndpoint(scopes, true))
}

func (h *Handler) rampwayCompletionEndpoint(scopes map[string]rampwayCompletionScope, bind bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := chi.URLParam(r, "scope")
		scope, ok := scopes[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if bind {
			provided := sha256.Sum256([]byte(r.Header.Get("Authorization")))
			expected := sha256.Sum256([]byte("Bearer " + scope.BindingToken))
			if subtle.ConstantTimeCompare(provided[:], expected[:]) != 1 {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
		if err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		var input rampwayCompletionBinding
		var event rampwayCompletionEvent
		if bind {
			if json.Unmarshal(body, &input) != nil || !input.SourceTaskID.Valid || !scope.matches(input.rampwayRunIdentity) {
				http.Error(w, "Invalid deployment binding", http.StatusBadRequest)
				return
			}
		} else {
			if !verifyHubSignature(scope.SigningSecret, r.Header.Get("X-Hub-Signature-256"), body) {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			if json.Unmarshal(body, &event) != nil || !event.valid(r.Header) || !scope.matches(event.rampwayRunIdentity) {
				http.Error(w, "Invalid deployment completion", http.StatusBadRequest)
				return
			}
			input.rampwayRunIdentity = event.rampwayRunIdentity
		}

		if err := h.recordRampwayCompletion(r, name, scope, input, event, body); err != nil {
			switch {
			case errors.Is(err, errRampwayWorkspaceGone):
				http.NotFound(w, r)
			case errors.Is(err, errRampwayConflict):
				http.Error(w, "Conflicting deployment association", http.StatusConflict)
			case errors.Is(err, service.ErrRampwayCompletionOwner):
				http.Error(w, "Deployment owner unavailable", http.StatusConflict)
			default:
				slog.Error("Rampway completion transaction failed", "scope", name, "run_id", util.UUIDToString(input.RunID), "error", err)
				http.Error(w, "Deployment completion unavailable", http.StatusServiceUnavailable)
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (e rampwayCompletionEvent) valid(headers http.Header) bool {
	switch e.Status {
	case "succeeded", "failed", "interrupted", "reconciliation_required":
	default:
		return false
	}
	id := util.UUIDToString(e.ID)
	return e.Event == "deployment.run.completed" && e.ID.Valid && e.FinishedAtMS > 0 &&
		id == headers.Get("X-Rampway-Delivery") && id == headers.Get("Idempotency-Key")
}

func (h *Handler) recordRampwayCompletion(r *http.Request, name string, scope rampwayCompletionScope, input rampwayCompletionBinding, event rampwayCompletionEvent, body []byte) error {
	ctx := r.Context()
	tx, err := h.TaskService.TxStarter.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	q := h.Queries.WithTx(tx)
	if err := q.LockWorkspaceRampwayCompletionWriter(ctx, scope.WorkspaceID); err != nil {
		return err
	}
	if _, err := q.GetRampwayCompletionWorkspace(ctx, scope.WorkspaceID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errRampwayWorkspaceGone
		}
		return err
	}

	// A receipt and a binding must observe each other even when both arrive first
	// on different API replicas. Serialize by immutable mount and run identity.
	name = scope.storageKey(name)
	key := "rampway-completion:" + name + ":" + util.UUIDToString(input.RunID)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", key); err != nil {
		return err
	}

	if input.SourceTaskID.Valid {
		inserted, err := q.InsertRampwayCompletionBinding(ctx, db.InsertRampwayCompletionBindingParams{
			WorkspaceID: scope.WorkspaceID, Scope: name, RunID: input.RunID, Revision: input.Revision, SourceTaskID: input.SourceTaskID,
		})
		if err != nil {
			return err
		}
		if inserted != 0 {
			if err := h.TaskService.AuthorizeRampwayCompletionBinding(ctx, tx, scope.WorkspaceID, scope.ProjectID, input.SourceTaskID); err != nil {
				return err
			}
		}
	} else {
		inserted, err := q.InsertRampwayCompletionReceipt(ctx, db.InsertRampwayCompletionReceiptParams{
			WorkspaceID: scope.WorkspaceID, Scope: name, EventID: event.ID, RunID: event.RunID, Revision: event.Revision, Body: body,
		})
		if err != nil {
			return err
		}
		if inserted == 0 {
			original, err := q.GetRampwayCompletionReceiptBody(ctx, db.GetRampwayCompletionReceiptBodyParams{WorkspaceID: scope.WorkspaceID, Scope: name, EventID: event.ID})
			if err != nil {
				return err
			}
			if !bytes.Equal(original, body) {
				return errRampwayConflict
			}
		}
	}

	binding, err := q.GetRampwayCompletionBinding(ctx, db.GetRampwayCompletionBindingParams{WorkspaceID: scope.WorkspaceID, Scope: name, RunID: input.RunID})
	if errors.Is(err, pgx.ErrNoRows) {
		return tx.Commit(ctx)
	}
	if err != nil {
		return err
	}
	if input.SourceTaskID.Valid && (input.SourceTaskID != binding.SourceTaskID || input.Revision != binding.Revision) {
		return errRampwayConflict
	}
	if binding.ContinuationTaskID.Valid || input.Revision != binding.Revision {
		return tx.Commit(ctx)
	}

	receipt, err := q.FindRampwayCompletionReceipt(ctx, db.FindRampwayCompletionReceiptParams{
		WorkspaceID: scope.WorkspaceID, Scope: name, RunID: input.RunID, Revision: binding.Revision,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return tx.Commit(ctx)
	}
	if err != nil {
		return err
	}

	task, err := h.TaskService.EnqueueRampwayCompletion(ctx, tx, scope.WorkspaceID, scope.ProjectID,
		binding.SourceTaskID, receipt.EventID, scope.Project, scope.Stage, binding.Revision, input.RunID)
	if err != nil {
		// An unavailable source owner can prevent dispatch while the signed
		// receipt remains valid. Retain the receipt and signal the conflict to the sender.
		if !input.SourceTaskID.Valid && errors.Is(err, service.ErrRampwayCompletionOwner) {
			if commitErr := tx.Commit(ctx); commitErr != nil {
				return commitErr
			}
		}
		return err
	}
	if err := q.AttachRampwayContinuationTask(ctx, db.AttachRampwayContinuationTaskParams{
		WorkspaceID: scope.WorkspaceID, Scope: name, RunID: input.RunID, ContinuationTaskID: task.ID,
	}); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}
	h.TaskService.BroadcastTaskQueued(ctx, task)
	h.TaskService.NotifyTaskEnqueued(ctx, task)
	return nil
}
