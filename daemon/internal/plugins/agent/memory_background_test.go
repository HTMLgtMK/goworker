package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/extractor"
	"github.com/tinguo/goworker/ai-memory/scheduler"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestMemoryBackgroundRecoversEvidenceAndPersistsCandidatesOnly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	owner, err := memory.NewAuthority("owner-background-test")
	if err != nil {
		t.Fatal(err)
	}

	repo, err := session.OpenRepository(filepath.Join(root, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if repo != nil {
			_ = repo.Close()
		}
	})
	sessionStore, err := repo.Create(ctx, session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := sessionStore.SessionID()
	incarnation, err := sessionStore.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	grant := owner.IssueRunGrant(sessionID, incarnation, memory.EvidenceSourceCLI, true)
	committer, err := session.NewEvidenceCommitter(sessionStore, owner)
	if err != nil {
		t.Fatal(err)
	}
	inputID := "m_background_input"
	_, eligible, err := committer.CommitAdmittedInput([]core.Message{
		{MsgID: inputID, Role: "user", Content: "Please respond in English."},
		{MsgID: "m_background_assistant", Role: "assistant", Content: "ASSISTANT_PRIVATE_SECRET"},
	}, inputID, grant)
	if err != nil {
		t.Fatalf("commit admitted input: %v", err)
	}
	if !eligible {
		t.Fatal("committed input was not marked eligible")
	}
	if err := repo.Close(); err != nil {
		t.Fatalf("close session repository before recovery: %v", err)
	}
	repo = nil

	// Reopen the repository so the reader must recover published evidence from JSONL.
	repo, err = session.OpenRepository(filepath.Join(root, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	sessionStore, err = repo.Open(sessionID)
	if err != nil {
		t.Fatalf("reopen session store: %v", err)
	}
	sessionReader := session.NewEvidenceReader(repo)
	snapshot, err := sessionReader.Read(ctx, session.EvidenceRequest{
		OwnerID: string(owner.OwnerID()), SessionID: sessionID, IncarnationID: incarnation, Limit: 128,
	})
	if err != nil {
		t.Fatalf("read recovered evidence: %v", err)
	}
	if len(snapshot.Originals) != 1 || snapshot.Originals[0].Ref.MessageID != inputID {
		t.Fatalf("recovered originals = %+v, want only admitted input %q", snapshot.Originals, inputID)
	}

	dbPath := filepath.Join(root, "memory.sqlite")
	memoryStore, err := sqlite.Open(dbPath, owner.OwnerID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if memoryStore != nil {
			_ = memoryStore.Close()
		}
	})
	reader := &backgroundEvidenceReader{
		reader: sessionReader, ownerID: string(owner.OwnerID()), sessionID: sessionID,
		incarnation: incarnation, branchID: "branch-background-test",
	}
	provider := &backgroundCaptureProvider{}
	pipeline := extractor.New(provider)
	adapter := &backgroundExtractorAdapter{reader: sessionReader, store: memoryStore, extractor: pipeline}
	config := scheduler.Config{
		MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100, MaxTokensPerJob: 80,
		Now: func() time.Time { return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC) },
	}
	worker := scheduler.New(memoryStore, reader, adapter, config)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatalf("run extraction: %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d, want 1", provider.calls)
	}
	if len(provider.request.Evidence) != 1 {
		t.Fatalf("provider evidence count = %d, want only the admitted projection", len(provider.request.Evidence))
	}
	if provider.request.MaxOutputTokens != 40 {
		t.Fatalf("provider token allowance = %d, want 40", provider.request.MaxOutputTokens)
	}
	if len(provider.requestJSON) == 0 {
		t.Fatal("provider did not capture a serialized request")
	}
	for _, required := range []string{`"kind":"preference"`, `"field":"response_language"`, `"value":"en"`, `"alias":"evidence-m_background_input"`, `"max_output_tokens":40`} {
		if !strings.Contains(string(provider.requestJSON), required) {
			t.Errorf("provider request lacks %s: %s", required, provider.requestJSON)
		}
	}
	for _, excluded := range []string{"Please respond in English.", "ASSISTANT_PRIVATE_SECRET"} {
		if strings.Contains(string(provider.requestJSON), excluded) {
			t.Errorf("provider request contains unprojected content %q: %s", excluded, provider.requestJSON)
		}
	}
	assertBackgroundCandidateOnly(t, dbPath, owner.OwnerID(), 1)

	if err := memoryStore.Close(); err != nil {
		t.Fatalf("close memory store before recovery: %v", err)
	}
	memoryStore = nil
	memoryStore, err = sqlite.Open(dbPath, owner.OwnerID())
	if err != nil {
		t.Fatalf("reopen memory store: %v", err)
	}
	adapter.store = memoryStore
	worker = scheduler.New(memoryStore, reader, adapter, config)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatalf("reconcile after reopening memory store: %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls after recovery = %d, want no repeat call", provider.calls)
	}
	assertBackgroundCandidateOnly(t, dbPath, owner.OwnerID(), 1)
}

type backgroundEvidenceReader struct {
	reader      *session.EvidenceReader
	ownerID     string
	sessionID   string
	incarnation string
	branchID    string
}

func (r *backgroundEvidenceReader) ListEligible(ctx context.Context) ([]scheduler.Snapshot, error) {
	evidence, err := r.reader.Read(ctx, session.EvidenceRequest{
		OwnerID: r.ownerID, SessionID: r.sessionID, IncarnationID: r.incarnation, Limit: 128,
	})
	if err != nil {
		return nil, err
	}
	refs := make([]scheduler.EvidenceRef, 0, len(evidence.Originals))
	for _, original := range evidence.Originals {
		refs = append(refs, scheduler.EvidenceRef{
			MessageID: original.Ref.MessageID, HeadOffset: original.Ref.HeadOffset,
		})
	}
	if len(refs) == 0 {
		return nil, nil
	}
	return []scheduler.Snapshot{{
		SessionID: r.sessionID, Incarnation: r.incarnation, BranchID: r.branchID,
		HeadOffset: evidence.CapturedHeadOffset, Trigger: "committed", Idle: true, Refs: refs,
	}}, nil
}

type backgroundExtractorAdapter struct {
	reader    *session.EvidenceReader
	store     *sqlite.Store
	extractor *extractor.Service
}

func (a *backgroundExtractorAdapter) Extract(ctx context.Context, batch scheduler.Batch) (scheduler.Result, error) {
	snapshot, err := a.reader.Read(ctx, session.EvidenceRequest{
		OwnerID: string(a.store.OwnerID()), SessionID: batch.SessionID,
		IncarnationID: batch.Incarnation, Limit: 128,
	})
	if err != nil {
		return scheduler.Result{}, err
	}
	selected := make(map[scheduler.EvidenceRef]struct{}, len(batch.Evidence))
	for _, ref := range batch.Evidence {
		selected[ref] = struct{}{}
	}
	statements := make([]extractor.UserStatement, 0, len(batch.Evidence))
	for _, original := range snapshot.Originals {
		ref := scheduler.EvidenceRef{MessageID: original.Ref.MessageID, HeadOffset: original.Ref.HeadOffset}
		if _, ok := selected[ref]; !ok {
			continue
		}
		statements = append(statements, extractor.UserStatement{
			Alias: "evidence-" + original.Ref.MessageID, Role: original.Message.Role,
			Trusted: true, Text: original.Message.Content,
		})
	}
	result, err := a.extractor.Extract(ctx, extractor.EvidenceBatch{
		MaxOutputTokens: batch.BudgetTokens, Statements: statements,
	})
	if err != nil {
		return scheduler.Result{}, err
	}
	candidates := make([]sqlite.Candidate, 0, len(result.Assertions))
	for i, assertion := range result.Assertions {
		payload, err := json.Marshal(assertion)
		if err != nil {
			return scheduler.Result{}, err
		}
		candidates = append(candidates, sqlite.Candidate{
			ID: fmt.Sprintf("%s-candidate-%d", batch.ID, i+1), Payload: payload,
		})
	}
	return scheduler.Result{Candidates: candidates}, nil
}

type backgroundCaptureProvider struct {
	calls       int
	request     extractor.ProviderRequest
	requestJSON []byte
}

func (p *backgroundCaptureProvider) Extract(_ context.Context, request extractor.ProviderRequest) ([]byte, error) {
	p.calls++
	p.request = request
	encoded, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	p.requestJSON = append([]byte(nil), encoded...)
	response, err := json.Marshal(extractor.Result{Assertions: []extractor.Assertion{{
		Kind: "preference", Field: "response_language", Value: "en",
		AssertionType: "statement", SourceAliases: []string{request.Evidence[0].Alias},
	}}})
	return response, err
}

func assertBackgroundCandidateOnly(t *testing.T, dbPath string, owner memory.OwnerID, wantCandidates int) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var candidates, items int
	if err := db.QueryRow(`SELECT COUNT(*) FROM memory_candidates WHERE owner_id = ?`, string(owner)).Scan(&candidates); err != nil {
		t.Fatalf("count candidates: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ?`, string(owner)).Scan(&items); err != nil {
		t.Fatalf("count formal memory items: %v", err)
	}
	if candidates != wantCandidates || items != 0 {
		t.Fatalf("candidate-only state = candidates:%d items:%d, want candidates:%d items:0", candidates, items, wantCandidates)
	}
}
