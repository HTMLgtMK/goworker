// Package httpapi exposes the stable REST + SSE Workflow API. It is an adapter
// over Workflow application services and contains no Runtime protocol logic.
package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tinguo/goworker/ai-dispatch/workflow"
)

type Principal struct {
	ID   string
	Type string
}
type Authenticator interface {
	Authenticate(*http.Request) (Principal, error)
}
type Authorizer interface {
	Authorize(context.Context, Principal, string, string) error
}
type IDGenerator func() (string, error)

type Store interface {
	workflow.WorkflowCommandRepository
	workflow.WorkflowReadRepository
	workflow.WorkflowRepository
	workflow.InteractionCommandRepository
	workflow.WorkflowEntityQueryRepository
	workflow.WorkflowExecutionLookup
	workflow.FeatureIdempotencyRepository
}
type PlanChanger interface {
	ApplyChange(context.Context, string, int64, workflow.PlanChangeSet, string) (workflow.PlanRevision, error)
}

// FeatureLister is optional: stores that can enumerate Features (SQLite, and
// later any server-grade store) enable GET /v1/features for the Feature Console.
type FeatureLister interface {
	ListFeatures(context.Context, int) ([]workflow.Feature, error)
}

type Server struct {
	store      Store
	plans      PlanChanger
	auth       Authenticator
	authorizer Authorizer
	newID      IDGenerator
	poll       time.Duration
	mux        *http.ServeMux
}

type Option func(*Server)

func WithPollInterval(v time.Duration) Option {
	return func(s *Server) {
		if v > 0 {
			s.poll = v
		}
	}
}
func New(store Store, plans PlanChanger, auth Authenticator, authorizer Authorizer, newID IDGenerator, options ...Option) (*Server, error) {
	if store == nil || plans == nil || auth == nil || authorizer == nil || newID == nil {
		return nil, errors.New("workflow http api: store, plan service, authentication, authorization and id generator are required")
	}
	s := &Server{store: store, plans: plans, auth: auth, authorizer: authorizer, newID: newID, poll: time.Second, mux: http.NewServeMux()}
	for _, o := range options {
		if o != nil {
			o(s)
		}
	}
	s.routes()
	return s, nil
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }
func (s *Server) routes() {
	s.mux.HandleFunc("POST /v1/features", s.createFeature)
	if _, ok := any(s.store).(FeatureLister); ok {
		s.mux.HandleFunc("GET /v1/features", s.listFeatures)
	}
	s.mux.HandleFunc("GET /v1/features/{featureID}", s.getFeature)
	s.mux.HandleFunc("GET /v1/features/{featureID}/result", s.getFeatureResult)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}", s.getWorkflow)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/result", s.getWorkflowResult)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/tasks", s.listTasks)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/tasks/{taskID}", s.getTask)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/executions", s.listExecutions)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/executions/{executionID}", s.getExecution)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/interactions/{interactionID}", s.getInteraction)
	s.mux.HandleFunc("POST /v1/workflows/{workflowID}/interactions", s.createInteraction)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/board", s.board)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/interactions", s.listInteractions)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/plan/revisions", s.planHistory)
	s.mux.HandleFunc("POST /v1/workflows/{workflowID}/plan", s.changePlan)
	s.mux.HandleFunc("GET /v1/workflows/{workflowID}/events", s.events)
	s.mux.HandleFunc("POST /v1/workflows/{workflowID}/interactions/{interactionID}/resolve", s.resolveInteraction)
}
func (s *Server) principal(w http.ResponseWriter, r *http.Request, resource, action string) (Principal, bool) {
	p, err := s.auth.Authenticate(r)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "unauthorized", err.Error())
		return Principal{}, false
	}
	if err := s.authorizer.Authorize(r.Context(), p, resource, action); err != nil {
		writeError(w, http.StatusForbidden, "forbidden", err.Error())
		return Principal{}, false
	}
	return p, true
}
func (s *Server) createFeature(w http.ResponseWriter, r *http.Request) {
	p, ok := s.principal(w, r, "features", "create")
	if !ok {
		return
	}
	var req struct {
		Title            string                      `json:"title"`
		Description      string                      `json:"description"`
		Requester        workflow.WorkflowRequester  `json:"requester"`
		Plan             workflow.WorkflowPlan       `json:"plan"`
		Orchestrator     workflow.OrchestratorConfig `json:"orchestrator"`
		CompletionPolicy workflow.CompletionPolicy   `json:"completion_policy"`
	}
	if err := decodeJSON(r.Body, &req); err != nil {
		writeError(w, 400, "invalid_request", err.Error())
		return
	}
	if strings.TrimSpace(req.Title) == "" {
		writeError(w, 400, "invalid_request", "title is required")
		return
	}
	featureID, err := s.newID()
	if err != nil {
		writeError(w, 500, "id_generation_failed", err.Error())
		return
	}
	workflowID, err := s.newID()
	if err != nil {
		writeError(w, 500, "id_generation_failed", err.Error())
		return
	}
	now := time.Now().UTC()
	requester := req.Requester
	// The authenticated principal is authoritative; request JSON cannot
	// impersonate another user or Agent.
	requester.PrincipalID = p.ID
	requester.PrincipalType = p.Type
	req.Requester = requester
	requestBytes, err := json.Marshal(req)
	if err != nil {
		writeError(w, 500, "request_hash_failed", err.Error())
		return
	}
	requestHash := sha256.Sum256(requestBytes)
	idempotencyKey := r.Header.Get("Idempotency-Key")
	idempotencyHash := ""
	if idempotencyKey != "" {
		idempotencyHash = hex.EncodeToString(requestHash[:])
	}
	feature := workflow.Feature{ID: featureID, Title: req.Title, IdempotencyKey: idempotencyKey, IdempotencyHash: idempotencyHash, Description: req.Description, Requester: requester, Status: workflow.FeatureAccepted, CompletionPolicy: req.CompletionPolicy, Version: 1, CreatedAt: now, UpdatedAt: now}
	wf := workflow.Workflow{ID: workflowID, FeatureID: featureID, Status: workflow.WorkflowCreated, CurrentPlanRevision: 1, Orchestrator: req.Orchestrator, Requester: requester, Version: 1, CreatedAt: now, UpdatedAt: now}
	if err := s.store.CreateWorkflow(r.Context(), feature, wf, req.Plan); err != nil {
		if feature.IdempotencyKey != "" {
			if existing, lookupErr := s.store.GetFeatureByIdempotencyKey(r.Context(), feature.IdempotencyKey); lookupErr == nil {
				if current, currentErr := s.store.GetFeature(r.Context(), existing.ID); currentErr == nil {
					existing = current
				}
				if existing.IdempotencyHash != feature.IdempotencyHash {
					writeError(w, http.StatusConflict, "idempotency_conflict", "Idempotency-Key was already used with a different request")
					return
				}
				if existingWorkflow, workflowErr := s.store.GetWorkflow(r.Context(), existing.CurrentWorkflowID); workflowErr == nil {
					writeJSON(w, http.StatusAccepted, map[string]any{"feature": existing, "workflow": existingWorkflow, "status_url": "/v1/workflows/" + existingWorkflow.ID, "events_url": "/v1/workflows/" + existingWorkflow.ID + "/events"})
					return
				}
			}
		}
		writeError(w, 400, "workflow_create_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"feature": feature, "workflow": wf, "status_url": "/v1/workflows/" + workflowID, "events_url": "/v1/workflows/" + workflowID + "/events"})
}
func (s *Server) getFeature(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("featureID")
	if _, ok := s.principal(w, r, "feature:"+id, "read"); !ok {
		return
	}
	v, err := s.store.GetFeature(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) getFeatureResult(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("featureID")
	if _, ok := s.principal(w, r, "feature:"+id, "read"); !ok {
		return
	}
	feature, err := s.store.GetFeature(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	results := make([]workflow.WorkflowResult, 0, len(feature.WorkflowIDs))
	for _, workflowID := range feature.WorkflowIDs {
		input, err := s.store.LoadOrchestrationInput(r.Context(), workflowID, "")
		if err != nil {
			writeStoreError(w, err)
			return
		}
		results = append(results, workflow.BuildWorkflowResult(input))
	}
	writeJSON(w, 200, workflow.BuildFeatureResult(feature, results))
}
func (s *Server) getWorkflowResult(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	input, err := s.store.LoadOrchestrationInput(r.Context(), id, "")
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, workflow.BuildWorkflowResult(input))
}

func (s *Server) getWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.GetWorkflow(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.Tasks(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) board(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	input, err := s.store.LoadOrchestrationInput(r.Context(), id, "")
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, workflow.BuildWorkflowBoard(input))
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.GetTask(r.Context(), id, r.PathValue("taskID"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) listExecutions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.Executions(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) getExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.GetExecutionByID(r.Context(), id, r.PathValue("executionID"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) getInteraction(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.GetInteraction(r.Context(), id, r.PathValue("interactionID"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) createInteraction(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "interact"); !ok {
		return
	}
	var req struct {
		TaskID      string                   `json:"task_id"`
		ExecutionID string                   `json:"execution_id"`
		Type        workflow.InteractionType `json:"type"`
		Request     map[string]any           `json:"request"`
	}
	if err := decodeJSON(r.Body, &req); err != nil {
		writeError(w, 400, "invalid_request", err.Error())
		return
	}
	interactionID, err := s.newID()
	if err != nil {
		writeError(w, 500, "id_generation_failed", err.Error())
		return
	}
	eventID, err := s.newID()
	if err != nil {
		writeError(w, 500, "id_generation_failed", err.Error())
		return
	}
	v, err := s.store.CreateInteraction(r.Context(), workflow.Interaction{ID: interactionID, WorkflowID: id, TaskID: req.TaskID, ExecutionID: req.ExecutionID, Type: req.Type, IdempotencyKey: r.Header.Get("Idempotency-Key"), Status: workflow.InteractionPending, Request: req.Request}, eventID, "")
	if err != nil {
		writeError(w, 409, "interaction_create_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, v)
}

// listFeatures enumerates stored Features for the Feature Console list view.
func (s *Server) listFeatures(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.principal(w, r, "features", "read"); !ok {
		return
	}
	lister, ok := any(s.store).(FeatureLister)
	if !ok {
		writeError(w, http.StatusNotImplemented, "not_implemented", "workflow http api: store does not support feature listing")
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	v, err := lister.ListFeatures(r.Context(), limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}

func (s *Server) listInteractions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	v, err := s.store.Interactions(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) planHistory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "read"); !ok {
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	v, err := s.store.PlanRevisionHistory(r.Context(), id, after, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) changePlan(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "write"); !ok {
		return
	}
	var req struct {
		ExpectedRevision int64                  `json:"expected_revision"`
		Change           workflow.PlanChangeSet `json:"change"`
		TurnID           string                 `json:"turn_id"`
	}
	if err := decodeJSON(r.Body, &req); err != nil {
		writeError(w, 400, "invalid_request", err.Error())
		return
	}
	revision, err := s.plans.ApplyChange(r.Context(), id, req.ExpectedRevision, req.Change, req.TurnID)
	if err != nil {
		writeError(w, 409, "plan_change_conflict", err.Error())
		return
	}
	writeJSON(w, 200, revision)
}
func (s *Server) resolveInteraction(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	if _, ok := s.principal(w, r, "workflow:"+id, "interact"); !ok {
		return
	}
	var req struct {
		Response    map[string]any `json:"response"`
		CausationID string         `json:"causation_id"`
	}
	if err := decodeJSON(r.Body, &req); err != nil {
		writeError(w, 400, "invalid_request", err.Error())
		return
	}
	eventID, err := s.newID()
	if err != nil {
		writeError(w, 500, "id_generation_failed", err.Error())
		return
	}
	v, err := s.store.ResolveInteraction(r.Context(), id, r.PathValue("interactionID"), req.Response, eventID, req.CausationID)
	if err != nil {
		writeError(w, 409, "interaction_resolution_failed", err.Error())
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("workflowID")
	principal, ok := s.principal(w, r, "workflow:"+id, "events")
	if !ok {
		return
	}
	if _, err := s.store.GetWorkflow(r.Context(), id); err != nil {
		writeStoreError(w, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, 500, "stream_unsupported", "streaming is not supported")
		return
	}
	cursor := int64(0)
	raw := r.Header.Get("Last-Event-ID")
	if raw == "" {
		raw = r.URL.Query().Get("after")
	}
	if raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeError(w, 400, "invalid_event_cursor", "Last-Event-ID must be a non-negative sequence")
			return
		}
		cursor = v
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	poll := time.NewTicker(s.poll)
	defer poll.Stop()
	for {
		if err := s.authorizer.Authorize(r.Context(), principal, "workflow:"+id, "events"); err != nil {
			return
		}
		events, err := s.store.EventsAfter(r.Context(), id, cursor, 200)
		if err != nil {
			return
		}
		for _, event := range events {
			payload, err := json.Marshal(event)
			if err != nil {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", event.Sequence, event.Type, payload); err != nil {
				return
			}
			cursor = event.Sequence
		}
		if len(events) > 0 {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-poll.C:
		}
	}
}
func decodeJSON(body io.Reader, target any) error {
	defer io.Copy(io.Discard, body)
	decoder := json.NewDecoder(io.LimitReader(body, 2<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain exactly one JSON value")
	}
	return nil
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}
func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, workflow.ErrFeatureNotFound), errors.Is(err, workflow.ErrWorkflowNotFound), errors.Is(err, workflow.ErrPlanNotFound), errors.Is(err, workflow.ErrTaskNotFound), errors.Is(err, workflow.ErrExecutionNotFound), errors.Is(err, workflow.ErrInteractionNotFound), errors.Is(err, workflow.ErrWorkflowEventNotFound):
		writeError(w, 404, "not_found", err.Error())
	case errors.Is(err, workflow.ErrWorkflowVersionConflict), errors.Is(err, workflow.ErrTaskVersionConflict), errors.Is(err, workflow.ErrExecutionVersionConflict), errors.Is(err, workflow.ErrTaskStateConflict), errors.Is(err, workflow.ErrPlanRevisionConflict), errors.Is(err, workflow.ErrInteractionAlreadyResolved), errors.Is(err, workflow.ErrInteractionIdempotencyConflict), errors.Is(err, workflow.ErrExecutionIdempotencyConflict), errors.Is(err, workflow.ErrActionIdempotencyConflict), errors.Is(err, workflow.ErrTaskHasActiveExecution), errors.Is(err, workflow.ErrTaskHasPendingInteraction), errors.Is(err, workflow.ErrTaskNotActive), errors.Is(err, workflow.ErrActiveExecutionExists), errors.Is(err, workflow.ErrTaskNotInCurrentPlan), errors.Is(err, workflow.ErrTaskDependenciesPending), errors.Is(err, workflow.ErrWorkflowHasActiveExecutions), errors.Is(err, workflow.ErrWorkflowCompletionNotReady), errors.Is(err, workflow.ErrInvalidStateTransition), errors.Is(err, workflow.ErrTaskIDAlreadyUsed):
		writeError(w, 409, "conflict", err.Error())
	default:
		writeError(w, 500, "internal_error", err.Error())
	}
}
