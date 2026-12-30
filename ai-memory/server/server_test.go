package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/retriever"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

const testToken = "memory-http-test-token-with-sufficient-entropy-42"

type testEnvelope struct {
	Data struct {
		ID       string `json:"id"`
		Revision uint64 `json:"revision"`
	} `json:"data"`
	Error *struct {
		Code string `json:"code"`
	} `json:"error"`
}

func newTestHandler(t *testing.T) (http.Handler, memory.Service) {
	t.Helper()
	owner := memory.OwnerID("owner_http_test_0123456789abcdef0123456789abcdef")
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher:        retriever.New(owner, store),
		Authority:       authority,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewHandler(service, []byte(testToken)), service
}

type durableHTTPJobRequester struct {
	store *sqlite.Store
}

func (r durableHTTPJobRequester) RequestMemoryJob(ctx context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	if input.Kind != memory.JobExtract || input.SessionID == "" {
		return memory.Job{}, memory.ErrUnavailable
	}
	const incarnation = "incarnation-http"
	generation, err := r.store.MarkDirty(ctx, input.SessionID, incarnation, input.SessionID+":"+incarnation, 100, "explicit")
	if err != nil {
		return memory.Job{}, err
	}
	if err := r.store.QueueExtraction(ctx, sqlite.ExtractionQueue{
		JobID: "job-http-durable", SessionID: input.SessionID, Incarnation: incarnation,
		Generation: generation, Evidence: []sqlite.EvidenceRef{{MessageID: "message-http", HeadOffset: 42}},
		MaxAttempts: 3, MaxQueued: 8,
	}); err != nil {
		return memory.Job{}, err
	}
	return r.store.GetJob(ctx, "job-http-durable")
}

func (r durableHTTPJobRequester) RetryMemoryJob(ctx context.Context, jobID string) (memory.Job, error) {
	return r.store.RetryJob(ctx, jobID)
}

func TestJobTriggerReturnsOnlyPersistedDurableJobID(t *testing.T) {
	owner := memory.OwnerID("owner_http_durable_test_0123456789abcdef0123456789abcdef")
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		JobRequester:    durableHTTPJobRequester{store: store},
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(service, []byte(testToken))
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/jobs", strings.NewReader(`{"kind":"extract","session_id":"session-http"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("job trigger status = %d, want %d; body=%q", response.Code, http.StatusAccepted, response.Body.String())
	}
	var accepted struct {
		Data struct {
			JobID string `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.Data.JobID != "job-http-durable" {
		t.Fatalf("accepted job ID = %q", accepted.Data.JobID)
	}
	persisted, err := store.GetJob(context.Background(), accepted.Data.JobID)
	if err != nil || persisted.Status != memory.JobQueued {
		t.Fatalf("accepted job was not durably queued: job=%+v err=%v", persisted, err)
	}
}

func TestItemRevisionsArePagedAndForgottenHistoryIsUnavailable(t *testing.T) {
	handler, service := newTestHandler(t)
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "http-revisions"}
	item, err := service.Remember(context.Background(), actor, memory.ManualInput{
		Key: "manual:revision-history", Category: memory.CategoryKnowledge,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "revision one",
	})
	if err != nil {
		t.Fatal(err)
	}
	item, err = service.Update(context.Background(), actor, memory.UpdateInput{
		ItemID: item.ID, ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{Key: "manual:revision-history", Category: memory.CategoryKnowledge,
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "revision two"},
	})
	if err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodGet, "/api/v1/memory/items/"+string(item.ID)+"/revisions?limit=1", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("revision list status=%d body=%q", response.Code, response.Body.String())
	}
	var firstPage struct {
		Data []memory.Item `json:"data"`
		Meta struct {
			NextCursor string `json:"next_cursor"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &firstPage); err != nil {
		t.Fatal(err)
	}
	if len(firstPage.Data) != 1 || firstPage.Data[0].Revision != 1 || firstPage.Meta.NextCursor == "" {
		t.Fatalf("first revision page = %+v", firstPage)
	}

	request = httptest.NewRequest(http.MethodGet, "/api/v1/memory/items/"+string(item.ID)+"/revisions?cursor="+firstPage.Meta.NextCursor+"&limit=1", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var secondPage struct {
		Data []memory.Item `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &secondPage); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(secondPage.Data) != 1 || secondPage.Data[0].Revision != item.Revision {
		t.Fatalf("second revision page status=%d data=%+v", response.Code, secondPage.Data)
	}

	if err := service.Forget(context.Background(), actor, item.ID, item.Revision); err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodGet, "/api/v1/memory/items/"+string(item.ID)+"/revisions", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("forgotten revisions status=%d, want 404; body=%q", response.Code, response.Body.String())
	}
}

func TestHTTPManagementGateResolvesConflictAndRetriesDurableJob(t *testing.T) {
	ctx := context.Background()
	owner := memory.OwnerID("owner_http_management_test_0123456789abcdef0123456789abcdef")
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		JobRequester:    durableHTTPJobRequester{store: store},
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(service, []byte(testToken))
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "http-management-gate"}
	target, err := service.Remember(ctx, actor, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	retryGeneration, err := store.MarkDirty(ctx, "session-http-retry", "inc-http-retry", "branch-http-retry", 24, "manual")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveExtraction(ctx, sqlite.ExtractionReservation{
		JobID: "job-http-retry", SessionID: "session-http-retry", Incarnation: "inc-http-retry",
		Generation: retryGeneration, Evidence: []sqlite.EvidenceRef{{MessageID: "message-http-retry", HeadOffset: 24}},
		MaxAttempts: 3, DailyQuota: 100, BudgetTokens: 10,
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := store.FailExtraction(ctx, "job-http-retry", "provider_error", 3, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	conflictGeneration, err := store.MarkDirty(ctx, "session-http-conflict", "inc-http-conflict", "branch-http-conflict", 48, "manual")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveExtraction(ctx, sqlite.ExtractionReservation{
		JobID: "extract-http-conflict", SessionID: "session-http-conflict", Incarnation: "inc-http-conflict",
		Generation: conflictGeneration, Evidence: []sqlite.EvidenceRef{{MessageID: "message-http-conflict", HeadOffset: 48}},
		MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteExtraction(ctx, sqlite.ExtractionCompletion{
		JobID: "extract-http-conflict", BatchID: "batch-http-conflict", ResultValid: true,
		Candidates: []sqlite.Candidate{{ID: "candidate-http-conflict", Payload: json.RawMessage(`{"kind":"preference","value":"fr"}`)}},
	}); err != nil {
		t.Fatal(err)
	}
	jobs, err := store.RecoverableConsolidations(ctx, now)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("recoverable conflict jobs = %+v, %v", jobs, err)
	}
	conflictJob := jobs[0]
	if _, err := store.StartConsolidation(ctx, conflictJob.JobID, 2, 100, 10, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyConsolidation(ctx, sqlite.ConsolidationApply{
		JobID: conflictJob.JobID, Attempt: 1, BatchID: conflictJob.BatchID,
		Decisions: []sqlite.ConsolidationDecision{{
			CandidateID: "candidate-http-conflict", Operation: sqlite.ConsolidationDeferConflict,
			TargetID: target.ID, ExpectedRevision: target.Revision, ReasonCode: sqlite.ConsolidationReason("ambiguous"),
		}},
	}, func(_ context.Context, _ sqlite.ConsolidationSource, finish func(sqlite.ConsolidationSourceState) error) error {
		return finish(sqlite.ConsolidationSourceCurrent)
	}); err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodGet, "/api/v1/memory/conflicts?status=open&limit=10", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var listed struct {
		Data []memory.Conflict `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(listed.Data) != 1 {
		t.Fatalf("HTTP conflict list status=%d data=%+v body=%q", response.Code, listed.Data, response.Body.String())
	}
	resolveBody := `{"expected_conflict_revision":1,"expected_target_revision":1,"resolution":"KEEP_EXISTING"}`
	request = httptest.NewRequest(http.MethodPost, "/api/v1/memory/conflicts/"+listed.Data[0].ID+"/resolve", strings.NewReader(resolveBody))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("HTTP conflict resolution status=%d body=%q", response.Code, response.Body.String())
	}
	resolved, err := service.GetConflict(ctx, actor, listed.Data[0].ID)
	if err != nil || resolved.Status != memory.ConflictResolved {
		t.Fatalf("resolved conflict = %+v, err=%v", resolved, err)
	}

	request = httptest.NewRequest(http.MethodPost, "/api/v1/memory/jobs/job-http-retry/retry", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var retryResponse struct {
		Data struct {
			JobID string `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &retryResponse); err != nil {
		t.Fatal(err)
	}
	retried, err := store.GetJob(ctx, "job-http-retry")
	if err != nil || response.Code != http.StatusAccepted || retryResponse.Data.JobID != retried.ID || !retried.RetryAt.IsZero() {
		t.Fatalf("HTTP retry status=%d response=%+v job=%+v err=%v", response.Code, retryResponse, retried, err)
	}
}

func TestHandlerRequiresBearerAndRejectsBrowserOrigins(t *testing.T) {
	handler, _ := newTestHandler(t)
	for _, tc := range []struct {
		name   string
		modify func(*http.Request)
		status int
	}{
		{name: "missing token", status: http.StatusUnauthorized},
		{name: "invalid token", status: http.StatusUnauthorized, modify: func(request *http.Request) {
			request.Header.Set("Authorization", "Bearer incorrect")
		}},
		{name: "browser origin", status: http.StatusForbidden, modify: func(request *http.Request) {
			request.Header.Set("Authorization", "Bearer "+testToken)
			request.Header.Set("Origin", "https://example.invalid")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/api/v1/memory/health", nil)
			if tc.modify != nil {
				tc.modify(request)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("status = %d, want %d; body=%q", response.Code, tc.status, response.Body.String())
			}
			if response.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("cache-control = %q, want no-store", response.Header().Get("Cache-Control"))
			}
		})
	}
}

func TestHandlerRejectsOversizedAndOwnerBearingRequests(t *testing.T) {
	handler, _ := newTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", strings.NewReader(strings.Repeat("x", (64<<10)+1)))
	request.Header.Set("Authorization", "Bearer "+testToken)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized request status = %d, want %d", response.Code, http.StatusRequestEntityTooLarge)
	}

	request = httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", strings.NewReader(`{"owner_id":"another-owner","category":"knowledge","scope":{"kind":"global"},"content":"private"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("owner-bearing request status = %d, want %d; body=%q", response.Code, http.StatusBadRequest, response.Body.String())
	}
}

func TestItemHTTPRevisionLifecycle(t *testing.T) {
	handler, service := newTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", bytes.NewBufferString(`{"key":"manual:http","category":"knowledge","scope":{"kind":"global"},"content":"remember this"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "create-http-item-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want %d; body=%q", response.Code, http.StatusCreated, response.Body.String())
	}
	var envelope testEnvelope
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Data.ID == "" || envelope.Data.Revision != 1 || response.Header().Get("ETag") != `"1"` {
		t.Fatalf("create result = %+v, etag=%q", envelope.Data, response.Header().Get("ETag"))
	}
	replayed := httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", strings.NewReader(`{"key":"manual:http","category":"knowledge","scope":{"kind":"global"},"content":"remember this"}`))
	replayed.Header.Set("Authorization", "Bearer "+testToken)
	replayed.Header.Set("Content-Type", "application/json")
	replayed.Header.Set("Idempotency-Key", "create-http-item-1")
	replayedResponse := httptest.NewRecorder()
	handler.ServeHTTP(replayedResponse, replayed)
	var replayedEnvelope testEnvelope
	if err := json.Unmarshal(replayedResponse.Body.Bytes(), &replayedEnvelope); err != nil {
		t.Fatal(err)
	}
	if replayedResponse.Code != http.StatusCreated || replayedEnvelope.Data.ID != envelope.Data.ID {
		t.Fatalf("same idempotency key replay status=%d item=%+v", replayedResponse.Code, replayedEnvelope.Data)
	}
	replayed = httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", strings.NewReader(`{"key":"manual:http","category":"knowledge","scope":{"kind":"global"},"content":"different content"}`))
	replayed.Header.Set("Authorization", "Bearer "+testToken)
	replayed.Header.Set("Content-Type", "application/json")
	replayed.Header.Set("Idempotency-Key", "create-http-item-1")
	replayedResponse = httptest.NewRecorder()
	handler.ServeHTTP(replayedResponse, replayed)
	if replayedResponse.Code != http.StatusConflict {
		t.Fatalf("mismatched idempotency replay status=%d, want %d", replayedResponse.Code, http.StatusConflict)
	}
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "http-test"}
	items, err := service.List(context.Background(), actor, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 10,
	})
	if err != nil || len(items) != 1 || items[0].ID != memory.ItemID(envelope.Data.ID) {
		t.Fatalf("service list after HTTP create = %+v, %v", items, err)
	}
	if _, err := service.Remember(context.Background(), actor, memory.ManualInput{
		Key: "manual:cli", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "created through command service",
	}); err != nil {
		t.Fatalf("create through shared service: %v", err)
	}
	request = httptest.NewRequest(http.MethodGet, "/api/v1/memory/items?category=knowledge&scope=global&limit=10", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var listed struct {
		Data []memory.Item `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(listed.Data) != 2 {
		t.Fatalf("HTTP list after direct service write status=%d items=%+v", response.Code, listed.Data)
	}
	archivedItem, err := service.Remember(context.Background(), actor, memory.ManualInput{
		Key: "manual:archive", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "archive this fact",
	})
	if err != nil {
		t.Fatal(err)
	}
	archivePath := "/api/v1/memory/items/" + string(archivedItem.ID) + "/archive"
	request = httptest.NewRequest(http.MethodPost, archivePath, nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("If-Match", `"1"`)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("archive status=%d body=%q", response.Code, response.Body.String())
	}

	itemPath := "/api/v1/memory/items/" + envelope.Data.ID
	request = httptest.NewRequest(http.MethodGet, itemPath, nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("ETag") != `"1"` {
		t.Fatalf("item read status=%d etag=%q body=%q", response.Code, response.Header().Get("ETag"), response.Body.String())
	}
	request = httptest.NewRequest(http.MethodPatch, itemPath, strings.NewReader(`{"content":"updated"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusPreconditionRequired {
		t.Fatalf("missing If-Match status = %d, want %d", response.Code, http.StatusPreconditionRequired)
	}

	request = httptest.NewRequest(http.MethodPatch, itemPath, strings.NewReader(`{"content":"updated"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("If-Match", `"0"`)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Match status = %d, want %d; body=%q", response.Code, http.StatusPreconditionFailed, response.Body.String())
	}
	request = httptest.NewRequest(http.MethodPatch, itemPath, strings.NewReader(`{"content":"updated"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("If-Match", `"1"`)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Header().Get("ETag") != `"2"` {
		t.Fatalf("successful patch status=%d etag=%q body=%q", response.Code, response.Header().Get("ETag"), response.Body.String())
	}
	request = httptest.NewRequest(http.MethodPatch, itemPath, strings.NewReader(`{"content":"invalid etag"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("If-Match", "invalid")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid If-Match status=%d, want %d", response.Code, http.StatusUnprocessableEntity)
	}

	request = httptest.NewRequest(http.MethodGet, "/api/v1/memory/items?limit="+strconv.Itoa(201), nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("oversized page status = %d, want %d", response.Code, http.StatusUnprocessableEntity)
	}

	request = httptest.NewRequest(http.MethodDelete, itemPath, nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("If-Match", `"2"`)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("forget status = %d, want %d; body=%q", response.Code, http.StatusNoContent, response.Body.String())
	}
	if cacheSize := len(handler.(*Handler).idempotency); cacheSize != 0 {
		t.Fatalf("idempotency cache retained forgotten item entry: size=%d", cacheSize)
	}
	if _, err := service.Get(context.Background(), actor, memory.ItemID(envelope.Data.ID)); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("forgotten item remained readable: %v", err)
	}
	request = httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", bytes.NewBufferString(`{"key":"manual:http","category":"knowledge","scope":{"kind":"global"},"content":"remember this"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "create-http-item-1")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var reRemembered testEnvelope
	if err := json.Unmarshal(response.Body.Bytes(), &reRemembered); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusCreated || reRemembered.Data.ID == envelope.Data.ID {
		t.Fatalf("explicit re-remember after forget status=%d result=%+v", response.Code, reRemembered.Data)
	}
}

func TestHandlerStatusAndQueueRoutesAreRedacted(t *testing.T) {
	handler, _ := newTestHandler(t)
	for _, path := range []string{
		"/api/v1/memory/health",
		"/api/v1/memory/stats",
		"/api/v1/memory/jobs?limit=50",
		"/api/v1/memory/conflicts?limit=50",
	} {
		t.Run(path, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, path, nil)
			request.Header.Set("Authorization", "Bearer "+testToken)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d; body=%q", response.Code, http.StatusOK, response.Body.String())
			}
			if strings.Contains(response.Body.String(), testToken) || strings.Contains(response.Body.String(), "provider_error") {
				t.Fatalf("response contains secret or raw provider detail: %q", response.Body.String())
			}
		})
	}
}

func TestIdempotencyCacheIsBoundedAndExpires(t *testing.T) {
	handler, _ := newTestHandler(t)
	concrete := handler.(*Handler)
	now := time.Now()
	for index := 0; index < maxIdempotencyEntries; index++ {
		concrete.idempotency[strconv.Itoa(index)] = idempotencyResult{expiresAt: now.Add(time.Hour)}
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", strings.NewReader(`{"key":"bounded-cache","category":"knowledge","scope":{"kind":"global"},"content":"cache test"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "one-more-key")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusTooManyRequests {
		t.Fatalf("full idempotency cache status = %d, want 429", response.Code)
	}
	for key, result := range concrete.idempotency {
		result.expiresAt = now.Add(-time.Second)
		concrete.idempotency[key] = result
	}
	concrete.pruneIdempotency(now)
	if len(concrete.idempotency) != 0 {
		t.Fatalf("expired idempotency entries remain: %d", len(concrete.idempotency))
	}
}

func TestHandlerEnforcesPerCredentialRateLimit(t *testing.T) {
	handler, _ := newTestHandler(t)
	for attempt := 0; attempt < 10000; attempt++ {
		request := httptest.NewRequest(http.MethodGet, "/api/v1/memory/health", nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code == http.StatusTooManyRequests {
			return
		}
		if response.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200 or 429", attempt+1, response.Code)
		}
	}
	t.Fatal("rate limit did not reject repeated requests")
}

func TestJobTriggerFailsClosedWhenDurableRequesterIsUnavailable(t *testing.T) {
	handler, _ := newTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/jobs", strings.NewReader(`{"kind":"extract","session_id":"session-http"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("job trigger status = %d, want %d; body=%q", response.Code, http.StatusServiceUnavailable, response.Body.String())
	}
	if strings.Contains(response.Body.String(), `"id":"`) {
		t.Fatalf("unavailable job trigger returned a fabricated ID: %q", response.Body.String())
	}
}

func TestHandlerUsesTypedSessionScope(t *testing.T) {
	handler, _ := newTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", strings.NewReader(`{"key":"session:session-a","category":"knowledge","scope":{"kind":"session","id":"session-a"},"content":"session-only fact"}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("session-scoped create status=%d body=%q", response.Code, response.Body.String())
	}

	for _, tc := range []struct {
		name  string
		scope string
		count int
	}{
		{name: "global does not cross into session", scope: `"kind":"global"`, count: 0},
		{name: "matching session sees item", scope: `"kind":"session","id":"session-a"`, count: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"query":"session-only fact","scope":{` + tc.scope + `},"categories":["knowledge"],"limit":10}`
			request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/search", strings.NewReader(body))
			request.Header.Set("Authorization", "Bearer "+testToken)
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusOK {
				t.Fatalf("search status=%d body=%q", response.Code, response.Body.String())
			}
			var result struct {
				Data []memory.Item `json:"data"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if len(result.Data) != tc.count {
				t.Fatalf("search returned %d items, want %d", len(result.Data), tc.count)
			}
		})
	}
}

func TestHandlerRejectsUnsupportedMethodsAndContentTypes(t *testing.T) {
	handler, _ := newTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memory/items", bytes.NewBufferString(`{}`))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "text/plain")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("content type status = %d, want %d", response.Code, http.StatusUnsupportedMediaType)
	}

	request = httptest.NewRequest(http.MethodPut, "/api/v1/memory/items", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("unsupported method status = %d, want %d", response.Code, http.StatusMethodNotAllowed)
	}
}
