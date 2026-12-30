package app

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/retriever"
	"github.com/tinguo/goworker/ai-memory/scheduler"
	memoryserver "github.com/tinguo/goworker/ai-memory/server"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func TestMemoryProfilesIsolateConcurrentHTTPWritesAndForgetRecovery(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	profileA, err := openMemoryProfile(filepath.Join(root, "config-a"), filepath.Join(root, "data-a"))
	if err != nil {
		t.Fatal(err)
	}
	defer profileA.Close()
	profileB, err := openMemoryProfile(filepath.Join(root, "config-b"), filepath.Join(root, "data-b"))
	if err != nil {
		t.Fatal(err)
	}
	defer profileB.Close()

	storeA, err := sqlite.Open(filepath.Join(profileA.DataDir(), "service.sqlite"), profileA.OwnerID())
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := sqlite.Open(filepath.Join(profileB.DataDir(), "service.sqlite"), profileB.OwnerID())
	if err != nil {
		_ = storeA.Close()
		t.Fatal(err)
	}
	defer storeB.Close()
	serviceA := newE2EMemoryService(t, profileA.OwnerID(), storeA)
	serviceB := newE2EMemoryService(t, profileB.OwnerID(), storeB)
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "memory-e2e"}

	itemA, err := serviceA.Remember(ctx, actor, memory.ManualInput{
		Key: "shared:session-fact", Category: memory.CategoryKnowledge,
		Scope: memory.Scope{Kind: memory.ScopeSession, ID: "session-a"}, Content: "profile-a-private-original",
	})
	if err != nil {
		t.Fatal(err)
	}
	itemAOtherSession, err := serviceA.Remember(ctx, actor, memory.ManualInput{
		Key: "shared:session-fact", Category: memory.CategoryKnowledge,
		Scope: memory.Scope{Kind: memory.ScopeSession, ID: "session-b"}, Content: "profile-a-other-session",
	})
	if err != nil {
		t.Fatal(err)
	}
	itemB, err := serviceB.Remember(ctx, actor, memory.ManualInput{
		Key: "shared:session-fact", Category: memory.CategoryKnowledge,
		Scope: memory.Scope{Kind: memory.ScopeSession, ID: "session-a"}, Content: "profile-b-private-sentinel",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := serviceA.Get(ctx, actor, itemB.ID); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("profile A read profile B item: %v", err)
	}
	if _, err := serviceB.Get(ctx, actor, itemA.ID); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("profile B read profile A item: %v", err)
	}

	handler := memoryserver.NewHandler(serviceA, []byte("memory-e2e-token-with-sufficient-entropy-0001"))
	extractor := &blockingE2EExtractor{started: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	releaseExtractor := func() { releaseOnce.Do(func() { close(extractor.release) }) }
	defer releaseExtractor()
	background := scheduler.New(storeA, e2eEvidenceReader{snapshot: scheduler.Snapshot{
		SessionID: "session-a", Incarnation: "e2e-incarnation", BranchID: "session-a:e2e-incarnation",
		HeadOffset: 64, Trigger: "explicit", Idle: true,
		Refs: []scheduler.EvidenceRef{{MessageID: "e2e-message", HeadOffset: 64}},
	}}, extractor, scheduler.Config{
		DailyTokenQuota: 100, MaxAttempts: 1, MaxJobsPerRun: 1, MaxTokensPerJob: 100,
	})
	backgroundDone := make(chan error, 1)
	go func() { backgroundDone <- background.RunOnce(ctx) }()
	<-extractor.started

	request := httptest.NewRequest(http.MethodPatch, "/api/v1/memory/items/"+string(itemA.ID), strings.NewReader(`{"content":"profile-a-private-updated"}`))
	request.Header.Set("Authorization", "Bearer memory-e2e-token-with-sufficient-entropy-0001")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("If-Match", `"1"`)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("HTTP mutation status=%d body=%q", response.Code, response.Body.String())
	}
	releaseExtractor()
	if err := <-backgroundDone; err != nil {
		t.Fatalf("concurrent scheduler run failed: %v", err)
	}
	updatedA, err := serviceA.Get(ctx, actor, itemA.ID)
	if err != nil || updatedA.Content != "profile-a-private-updated" || updatedA.Revision != 2 {
		t.Fatalf("profile A updated item = %+v, err=%v", updatedA, err)
	}
	otherSession, err := serviceA.Get(ctx, actor, itemAOtherSession.ID)
	if err != nil || otherSession.Content != "profile-a-other-session" {
		t.Fatalf("profile A other session item = %+v, err=%v", otherSession, err)
	}
	profileBItem, err := serviceB.Get(ctx, actor, itemB.ID)
	if err != nil || profileBItem.Content != "profile-b-private-sentinel" {
		t.Fatalf("profile B item changed or leaked: %+v, err=%v", profileBItem, err)
	}
	response = httptest.NewRecorder()
	request = httptest.NewRequest(http.MethodGet, "/api/v1/memory/items/"+string(itemB.ID), nil)
	request.Header.Set("Authorization", "Bearer memory-e2e-token-with-sufficient-entropy-0001")
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound || strings.Contains(response.Body.String(), profileBItem.Content) {
		t.Fatalf("cross-owner HTTP detail status=%d body=%q", response.Code, response.Body.String())
	}

	if err := serviceA.Forget(ctx, actor, itemA.ID, updatedA.Revision); err != nil {
		t.Fatalf("forget profile A item: %v", err)
	}
	if err := storeA.Close(); err != nil {
		t.Fatal(err)
	}
	if err := profileA.Close(); err != nil {
		t.Fatal(err)
	}
	profileA, err = openMemoryProfile(filepath.Join(root, "config-a"), filepath.Join(root, "data-a"))
	if err != nil {
		t.Fatal(err)
	}
	defer profileA.Close()
	storeA, err = sqlite.OpenExisting(filepath.Join(profileA.DataDir(), "service.sqlite"), profileA.OwnerID())
	if err != nil {
		t.Fatal(err)
	}
	defer storeA.Close()
	recoveredA := newE2EMemoryService(t, profileA.OwnerID(), storeA)
	if _, err := recoveredA.Get(ctx, actor, itemA.ID); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("forgotten item returned after profile reopen: %v", err)
	}
	if _, err := recoveredA.Get(ctx, actor, itemAOtherSession.ID); err != nil {
		t.Fatalf("unrelated session item lost after recovery: %v", err)
	}
	if _, err := serviceB.Get(ctx, actor, itemB.ID); err != nil {
		t.Fatalf("profile B item lost during profile A recovery: %v", err)
	}
}

type e2eEvidenceReader struct {
	snapshot scheduler.Snapshot
}

func (r e2eEvidenceReader) ListEligible(ctx context.Context) ([]scheduler.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return []scheduler.Snapshot{r.snapshot}, nil
}

type blockingE2EExtractor struct {
	started chan struct{}
	release chan struct{}
}

func (e *blockingE2EExtractor) Extract(ctx context.Context, _ scheduler.Batch) (scheduler.Result, error) {
	close(e.started)
	select {
	case <-e.release:
		return scheduler.Result{}, nil
	case <-ctx.Done():
		return scheduler.Result{}, ctx.Err()
	}
}

func newE2EMemoryService(t *testing.T, owner memory.OwnerID, store *sqlite.Store) memory.Service {
	t.Helper()
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}
