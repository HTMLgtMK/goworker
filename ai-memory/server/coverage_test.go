package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

type coverageService struct {
	memory.Service
	stats       memory.Stats
	statsErr    error
	conflict    memory.Conflict
	conflictErr error
	job         memory.Job
	jobErr      error
	jobs        []memory.Job
	jobsErr     error
}

func (s coverageService) Stats(context.Context, memory.Actor) (memory.Stats, error) {
	return s.stats, s.statsErr
}

func (s coverageService) ListJobs(context.Context, memory.Actor, memory.JobQuery) ([]memory.Job, error) {
	return s.jobs, s.jobsErr
}

func (s coverageService) GetJob(context.Context, memory.Actor, string) (memory.Job, error) {
	return s.job, s.jobErr
}

func (s coverageService) GetConflict(context.Context, memory.Actor, string) (memory.Conflict, error) {
	return s.conflict, s.conflictErr
}

func (s coverageService) ResolveConflict(context.Context, memory.Actor, memory.ResolveConflictInput) (memory.Conflict, error) {
	return s.conflict, s.conflictErr
}

func (s coverageService) RetryJob(context.Context, memory.Actor, string) (memory.Job, error) {
	return s.job, s.jobErr
}

func TestParseScope(t *testing.T) {
	tests := []struct {
		name    string
		kind    string
		id      string
		want    memory.Scope
		wantErr error
	}{
		{name: "omitted kind is global", want: memory.Scope{Kind: memory.ScopeGlobal}},
		{name: "explicit global", kind: "global", want: memory.Scope{Kind: memory.ScopeGlobal}},
		{name: "global rejects ID", kind: "global", id: "session-a", wantErr: memory.ErrInvalid},
		{name: "session scope", kind: "session", id: "session-a", want: memory.Scope{Kind: memory.ScopeSession, ID: "session-a"}},
		{name: "session requires ID", kind: "session", wantErr: memory.ErrInvalid},
		{name: "workspace is unsupported", kind: "workspace", id: "workspace-a", wantErr: memory.ErrUnsupportedScope},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseScope(tt.kind, tt.id)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("parseScope(%q, %q) error = %v, want %v", tt.kind, tt.id, err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Fatalf("parseScope(%q, %q) = %+v, want %+v", tt.kind, tt.id, got, tt.want)
			}
		})
	}
}

func TestWriteServiceErrorMappings(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{name: "unauthorized", err: fmt.Errorf("wrapped: %w", memory.ErrUnauthorized), status: http.StatusForbidden, code: "forbidden"},
		{name: "not found", err: memory.ErrNotFound, status: http.StatusNotFound, code: "not_found"},
		{name: "conflict", err: memory.ErrConflict, status: http.StatusConflict, code: "conflict"},
		{name: "queue full", err: memory.ErrQueueFull, status: http.StatusTooManyRequests, code: "queue_full"},
		{name: "invalid", err: memory.ErrInvalid, status: http.StatusUnprocessableEntity, code: "invalid_request"},
		{name: "unsupported scope", err: memory.ErrUnsupportedScope, status: http.StatusUnprocessableEntity, code: "invalid_request"},
		{name: "unavailable", err: memory.ErrUnavailable, status: http.StatusServiceUnavailable, code: "unavailable"},
		{name: "closed", err: memory.ErrClosed, status: http.StatusServiceUnavailable, code: "unavailable"},
		{name: "unexpected", err: errors.New("private provider detail"), status: http.StatusInternalServerError, code: "internal_error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			writeServiceError(response, tt.err)
			var got testEnvelope
			if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if response.Code != tt.status || got.Error == nil || got.Error.Code != tt.code {
				t.Fatalf("response = %d %q, want status %d code %q", response.Code, response.Body.String(), tt.status, tt.code)
			}
			if strings.Contains(response.Body.String(), "private provider detail") {
				t.Fatalf("response leaked internal error: %q", response.Body.String())
			}
		})
	}
}

func TestStatusEndpointsAndServiceErrors(t *testing.T) {
	tests := []struct {
		name     string
		path     string
		method   string
		service  coverageService
		status   int
		wantBody string
	}{
		{
			name: "health ready", path: "/api/v1/memory/health", method: http.MethodGet,
			service: coverageService{}, status: http.StatusOK, wantBody: `"ready":true`,
		},
		{
			name: "stats error", path: "/api/v1/memory/stats", method: http.MethodGet,
			service: coverageService{statsErr: memory.ErrClosed}, status: http.StatusServiceUnavailable, wantBody: `"code":"unavailable"`,
		},
		{
			name: "health error", path: "/api/v1/memory/health", method: http.MethodGet,
			service: coverageService{statsErr: memory.ErrUnauthorized}, status: http.StatusForbidden, wantBody: `"code":"forbidden"`,
		},
		{
			name: "categories", path: "/api/v1/memory/categories", method: http.MethodGet,
			service: coverageService{stats: memory.Stats{CategoryCounts: map[memory.Category]int{memory.CategoryKnowledge: 2}}},
			status:  http.StatusOK, wantBody: `"categories":["profile","preference","knowledge","experience","task"]`,
		},
		{
			name: "unsupported stats method", path: "/api/v1/memory/stats", method: http.MethodPost,
			service: coverageService{}, status: http.StatusMethodNotAllowed, wantBody: `"code":"method_not_allowed"`,
		},
		{
			name: "unsupported categories method", path: "/api/v1/memory/categories", method: http.MethodPost,
			service: coverageService{}, status: http.StatusMethodNotAllowed, wantBody: `"code":"method_not_allowed"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := NewHandler(tt.service, []byte(testToken))
			request := httptest.NewRequest(tt.method, tt.path, nil)
			request.Header.Set("Authorization", "Bearer "+testToken)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tt.status || !strings.Contains(response.Body.String(), tt.wantBody) {
				t.Fatalf("response = %d %q, want status %d containing %q", response.Code, response.Body.String(), tt.status, tt.wantBody)
			}
		})
	}
}

func TestConflictAndJobDetailEndpoints(t *testing.T) {
	tests := []struct {
		name     string
		path     string
		method   string
		body     string
		service  coverageService
		status   int
		wantBody string
	}{
		{
			name: "conflict detail", path: "/api/v1/memory/conflicts/conflict-a", method: http.MethodGet,
			service: coverageService{conflict: memory.Conflict{ID: "conflict-a"}}, status: http.StatusOK, wantBody: `"id":"conflict-a"`,
		},
		{
			name: "conflict detail service error", path: "/api/v1/memory/conflicts/missing", method: http.MethodGet,
			service: coverageService{conflictErr: memory.ErrNotFound}, status: http.StatusNotFound, wantBody: `"code":"not_found"`,
		},
		{
			name: "resolve revision conflict", path: "/api/v1/memory/conflicts/conflict-a/resolve", method: http.MethodPost,
			body:    `{"expected_conflict_revision":1,"resolution":"KEEP_EXISTING"}`,
			service: coverageService{conflictErr: memory.ErrConflict}, status: http.StatusPreconditionFailed, wantBody: `"code":"revision_mismatch"`,
		},
		{
			name: "job detail", path: "/api/v1/memory/jobs/job-a", method: http.MethodGet,
			service: coverageService{job: memory.Job{ID: "job-a"}}, status: http.StatusOK, wantBody: `"id":"job-a"`,
		},
		{
			name: "job detail service error", path: "/api/v1/memory/jobs/missing", method: http.MethodGet,
			service: coverageService{jobErr: memory.ErrNotFound}, status: http.StatusNotFound, wantBody: `"code":"not_found"`,
		},
		{
			name: "retry revision conflict", path: "/api/v1/memory/jobs/job-a/retry", method: http.MethodPost,
			service: coverageService{jobErr: memory.ErrConflict}, status: http.StatusPreconditionFailed, wantBody: `"code":"revision_mismatch"`,
		},
		{
			name: "empty conflict ID", path: "/api/v1/memory/conflicts/", method: http.MethodGet,
			service: coverageService{}, status: http.StatusNotFound, wantBody: `"code":"not_found"`,
		},
		{
			name: "unknown job suffix", path: "/api/v1/memory/jobs/job-a/unknown", method: http.MethodPost,
			service: coverageService{}, status: http.StatusNotFound, wantBody: `"code":"not_found"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := NewHandler(tt.service, []byte(testToken))
			request := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			request.Header.Set("Authorization", "Bearer "+testToken)
			if tt.body != "" {
				request.Header.Set("Content-Type", "application/json")
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tt.status || !strings.Contains(response.Body.String(), tt.wantBody) {
				t.Fatalf("response = %d %q, want status %d containing %q", response.Code, response.Body.String(), tt.status, tt.wantBody)
			}
		})
	}
}
