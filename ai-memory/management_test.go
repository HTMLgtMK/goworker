package memory_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/retriever"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func TestResolveConflictRejectsStaleTargetRevision(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-management-test")
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	owner := memory.OwnerID("owner-management-test")
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatalf("create authority: %v", err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatalf("create memory service: %v", err)
	}
	ctx := context.Background()
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "local-operator"}
	target, err := service.Remember(ctx, actor, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("remember target: %v", err)
	}

	generation, err := store.MarkDirty(ctx, "session-management", "incarnation-management", "branch-a", 24, "committed")
	if err != nil {
		t.Fatalf("mark session dirty: %v", err)
	}
	if err := store.ReserveExtraction(ctx, sqlite.ExtractionReservation{
		JobID: "extract-management", SessionID: "session-management", Incarnation: "incarnation-management",
		Generation: generation, Evidence: []sqlite.EvidenceRef{{MessageID: "message-management", HeadOffset: 24}},
		MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
	}, time.Now()); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	if err := store.CompleteExtraction(ctx, sqlite.ExtractionCompletion{
		JobID: "extract-management", BatchID: "batch-management", ResultValid: true,
		Candidates: []sqlite.Candidate{{ID: "candidate-management", Payload: json.RawMessage(`{"kind":"preference","value":"fr"}`)}},
	}); err != nil {
		t.Fatalf("complete extraction: %v", err)
	}
	jobs, err := store.RecoverableConsolidations(ctx, time.Now())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("recoverable consolidations = %+v, %v; want one queued job", jobs, err)
	}
	job := jobs[0]
	if _, err := store.StartConsolidation(ctx, job.JobID, 2, 100, 10, time.Now()); err != nil {
		t.Fatalf("start consolidation: %v", err)
	}
	if _, err := store.ApplyConsolidation(ctx, sqlite.ConsolidationApply{
		JobID: job.JobID, Attempt: 1, BatchID: job.BatchID,
		Decisions: []sqlite.ConsolidationDecision{{
			CandidateID: "candidate-management", Operation: sqlite.ConsolidationDeferConflict,
			TargetID: target.ID, ExpectedRevision: target.Revision, ReasonCode: sqlite.ConsolidationReason("ambiguous"),
		}},
	}, func(_ context.Context, _ sqlite.ConsolidationSource, finish func(sqlite.ConsolidationSourceState) error) error {
		return finish(sqlite.ConsolidationSourceCurrent)
	}); err != nil {
		t.Fatalf("persist conflict: %v", err)
	}
	conflicts, err := service.ListConflicts(ctx, actor, memory.ConflictQuery{Status: memory.ConflictOpen, Limit: 10})
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("open conflicts = %+v, %v; want one conflict", conflicts, err)
	}
	loadedConflict, err := service.GetConflict(ctx, actor, conflicts[0].ID)
	if err != nil || loadedConflict.ID != conflicts[0].ID {
		t.Fatalf("GetConflict() = %+v, %v; want conflict %q", loadedConflict, err, conflicts[0].ID)
	}
	defaultConflicts, err := service.ListConflicts(ctx, actor, memory.ConflictQuery{Limit: 10})
	if err != nil || len(defaultConflicts) != 1 || defaultConflicts[0].Status != memory.ConflictOpen {
		t.Fatalf("default conflict queue = %+v, %v; want only open conflicts", defaultConflicts, err)
	}

	updated, err := service.Update(ctx, actor, memory.UpdateInput{
		ItemID: target.ID, ExpectedRevision: target.Revision,
		ManualInput: memory.ManualInput{
			Key: target.Key, Category: target.Category, Scope: target.Scope, Value: json.RawMessage(`"de"`),
		},
	})
	if err != nil {
		t.Fatalf("advance conflict target revision: %v", err)
	}
	if _, err := service.ResolveConflict(ctx, actor, memory.ResolveConflictInput{
		ConflictID: conflicts[0].ID, ExpectedConflictRevision: conflicts[0].Revision,
		ExpectedTargetRevision: target.Revision, Resolution: memory.ConflictAcceptCandidate,
		Input: &memory.ManualInput{
			Key: target.Key, Category: target.Category, Scope: target.Scope, Value: json.RawMessage(`"fr"`),
		},
	}); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("ResolveConflict() stale target error = %v; want ErrConflict", err)
	}
	current, err := service.Get(ctx, actor, target.ID)
	if err != nil {
		t.Fatalf("read target after stale resolution: %v", err)
	}
	if current.Revision != updated.Revision || string(current.Value) != `"de"` {
		t.Fatalf("stale conflict resolution changed target: %+v", current)
	}
	stillOpen, err := service.ListConflicts(ctx, actor, memory.ConflictQuery{Status: memory.ConflictOpen, Limit: 10})
	if err != nil || len(stillOpen) != 1 || stillOpen[0].ID != conflicts[0].ID {
		t.Fatalf("stale resolution changed conflict state: %+v, %v", stillOpen, err)
	}
}

func TestServiceListsRetriesAndSummarizesOwnerJobs(t *testing.T) {
	store, _, _ := newManualService(t)
	owner := store.OwnerID()
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	requester := &storeJobRequester{store: store}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(), JobRequester: requester,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "local-operator"}
	now := time.Now().UTC()
	for _, spec := range []struct {
		jobID       string
		sessionID   string
		maxAttempts int
		retryAt     time.Time
	}{
		{jobID: "job-retryable", sessionID: "session-retryable", maxAttempts: 2, retryAt: now.Add(time.Hour)},
		{jobID: "job-exhausted", sessionID: "session-exhausted", maxAttempts: 1, retryAt: now.Add(time.Hour)},
	} {
		generation, err := store.MarkDirty(ctx, spec.sessionID, "incarnation-"+spec.sessionID, "branch", 24, "manual")
		if err != nil {
			t.Fatalf("mark %s dirty: %v", spec.jobID, err)
		}
		if err := store.ReserveExtraction(ctx, sqlite.ExtractionReservation{
			JobID: spec.jobID, SessionID: spec.sessionID, Incarnation: "incarnation-" + spec.sessionID,
			Generation: generation, Evidence: []sqlite.EvidenceRef{{MessageID: "message-" + spec.jobID, HeadOffset: 24}},
			MaxAttempts: spec.maxAttempts, DailyQuota: 100, BudgetTokens: 10,
		}, now); err != nil {
			t.Fatalf("reserve %s: %v", spec.jobID, err)
		}
		if err := store.FailExtraction(ctx, spec.jobID, "provider_error", spec.maxAttempts, now, spec.retryAt); err != nil {
			t.Fatalf("fail %s: %v", spec.jobID, err)
		}
	}
	jobs, err := service.ListJobs(ctx, actor, memory.JobQuery{Limit: 10})
	if err != nil || len(jobs) != 2 {
		t.Fatalf("list jobs = %+v, %v; want two owner jobs", jobs, err)
	}
	statuses := map[string]memory.JobStatus{}
	for _, job := range jobs {
		statuses[job.ID] = job.Status
	}
	if statuses["job-retryable"] != memory.JobRetryWait || statuses["job-exhausted"] != memory.JobFailed {
		t.Fatalf("job statuses = %+v", statuses)
	}
	stats, err := service.Stats(ctx, actor)
	if err != nil {
		t.Fatalf("read stats: %v", err)
	}
	if stats.Backlog != 1 || stats.FailedJobs != 1 || stats.UsageTokens != 20 {
		t.Fatalf("job stats = %+v; want backlog=1 failed=1 usage=20", stats)
	}
	retryable, err := service.RetryJob(ctx, actor, "job-retryable")
	if err != nil {
		t.Fatalf("retry job: %v", err)
	}
	if retryable.Status != memory.JobRetryWait || !retryable.RetryAt.IsZero() {
		t.Fatalf("expedited retry = %+v; want due retry_wait job", retryable)
	}
	if _, err := service.RetryJob(ctx, actor, "job-exhausted"); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("retry exhausted job error = %v; want ErrConflict", err)
	}
	if _, err := service.GetJob(ctx, actor, "not-owned-or-missing"); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("get unknown job error = %v; want ErrNotFound", err)
	}
}

func TestRequestJobFailsClosedWithoutDurableRequester(t *testing.T) {
	_, service, _ := newManualService(t)
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "local-operator"}
	if _, err := service.RequestJob(context.Background(), actor, memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: " session-a "}); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("RequestJob() non-canonical session ID error = %v; want ErrInvalid", err)
	}
	if _, err := service.RequestJob(context.Background(), actor, memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: "session-a"}); !errors.Is(err, memory.ErrUnavailable) {
		t.Fatalf("RequestJob() without requester error = %v; want ErrUnavailable", err)
	}
	if _, err := service.RetryJob(context.Background(), actor, "job-a"); !errors.Is(err, memory.ErrUnavailable) {
		t.Fatalf("RetryJob() without requester error = %v; want ErrUnavailable", err)
	}
}

type storeJobRequester struct {
	store *sqlite.Store
}

func (r *storeJobRequester) RequestMemoryJob(context.Context, memory.JobTriggerInput) (memory.Job, error) {
	return memory.Job{}, memory.ErrUnavailable
}

func (r *storeJobRequester) RetryMemoryJob(ctx context.Context, id string) (memory.Job, error) {
	return r.store.RetryJob(ctx, id)
}

type testJobRequester struct {
	triggerInput memory.JobTriggerInput
	triggerJob   memory.Job
	retryID      string
	retryJob     memory.Job
}

func (r *testJobRequester) RequestMemoryJob(_ context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	r.triggerInput = input
	return r.triggerJob, nil
}

func (r *testJobRequester) RetryMemoryJob(_ context.Context, id string) (memory.Job, error) {
	r.retryID = id
	return r.retryJob, nil
}

func TestServiceDelegatesDurableTriggerAndRetry(t *testing.T) {
	store, _, _ := newManualService(t)
	owner := store.OwnerID()
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	requester := &testJobRequester{
		triggerJob: memory.Job{ID: "extract-durable", Kind: memory.JobExtract, Status: memory.JobQueued},
		retryJob:   memory.Job{ID: "extract-retry", Kind: memory.JobExtract, Status: memory.JobRetryWait},
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(), JobRequester: requester,
	})
	if err != nil {
		t.Fatal(err)
	}
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "local-operator"}
	input := memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: "canonical-session"}
	job, err := service.RequestJob(context.Background(), actor, input)
	if err != nil || job.ID != requester.triggerJob.ID || requester.triggerInput != input {
		t.Fatalf("RequestJob() = %+v, %v; request = %+v", job, err, requester.triggerInput)
	}
	if _, err := service.RetryJob(context.Background(), actor, requester.retryJob.ID); err != nil {
		t.Fatalf("RetryJob() = %v", err)
	}
	if requester.retryID != requester.retryJob.ID {
		t.Fatalf("retry ID = %q, want %q", requester.retryID, requester.retryJob.ID)
	}
}
