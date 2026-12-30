package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestListRevisionsReturnsOwnerBoundSnapshotsAndPages(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key: "response-language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`), Tags: []string{"language"},
	})
	if err != nil {
		t.Fatal(err)
	}
	evidence := []memory.EvidenceRef{{
		Owner: store.ownerID, SessionID: "session-a", Incarnation: "incarnation-a", MessageID: "message-a", HeadOffset: 12,
	}}
	encodedEvidence, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, encodedEvidence, string(store.ownerID), string(item.ID)); err != nil {
		t.Fatal(err)
	}
	item, err = store.Update(ctx, memory.UpdateInput{
		ItemID: item.ID, ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key: item.Key, Category: item.Category, Scope: item.Scope,
			Value: json.RawMessage(`"zh"`), Tags: []string{"language", "updated"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	item, err = store.Archive(ctx, item.ID, item.Revision)
	if err != nil {
		t.Fatal(err)
	}

	first, err := store.ListRevisions(ctx, item.ID, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 2 || first[0].Revision != 1 || first[1].Revision != 2 {
		t.Fatalf("first revision page = %+v", first)
	}
	if first[1].Status != memory.ItemActive || first[1].Tags[1] != "updated" || len(first[1].Evidence) != 1 || first[1].Evidence[0].Owner != store.ownerID {
		t.Fatalf("revision snapshot did not decode fields: %+v", first[1])
	}
	second, err := store.ListRevisions(ctx, item.ID, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 || second[0].Revision != 3 || second[0].Status != memory.ItemArchived {
		t.Fatalf("second revision page = %+v", second)
	}
	if _, err := store.ListRevisions(ctx, "missing-item", 0, 10); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("missing item revisions error = %v, want not found", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.ListRevisions(cancelled, item.ID, 0, 10); err == nil {
		t.Fatal("cancelled revision read succeeded")
	}
}

func TestListRevisionsRejectsCorruptSnapshotJSON(t *testing.T) {
	for _, column := range []string{"tags_json", "provenance_json"} {
		t.Run(column, func(t *testing.T) {
			store := newTransactionTestStore(t)
			item, err := store.Remember(context.Background(), memory.ManualInput{
				Key: "revision-json", Category: memory.CategoryPreference,
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.db.Exec(`UPDATE memory_revisions SET `+column+` = 'not-json' WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)); err != nil {
				t.Fatal(err)
			}
			if _, err := store.ListRevisions(context.Background(), item.ID, 0, 10); err == nil {
				t.Fatal("corrupt snapshot JSON was accepted")
			}
		})
	}
}

func TestConflictQueriesResolveAndPreserveRevisionCAS(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	batch := seedT1CandidateBatch(t, store, 2)
	openA := insertTestConflict(t, store, batch.candidateIDs[0], "conflict-a", "", 0, nil, "ambiguous")
	openB := insertTestConflict(t, store, batch.candidateIDs[1], "conflict-b", "", 0, nil, "uncertain")

	page, err := store.ListConflicts(ctx, memory.ConflictQuery{Status: memory.ConflictOpen, Limit: 1})
	if err != nil || len(page) != 1 || page[0].ID != openA {
		t.Fatalf("first open conflict page = %+v, err=%v", page, err)
	}
	page, err = store.ListConflicts(ctx, memory.ConflictQuery{Status: memory.ConflictOpen, AfterID: openA, Limit: 2})
	if err != nil || len(page) != 1 || page[0].ID != openB {
		t.Fatalf("conflict cursor page = %+v, err=%v", page, err)
	}
	got, err := store.GetConflict(ctx, openA)
	if err != nil || got.Status != memory.ConflictOpen || got.Revision != 1 {
		t.Fatalf("GetConflict() = %+v, err=%v", got, err)
	}
	if _, err := store.GetConflict(ctx, ""); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("empty conflict ID error = %v", err)
	}
	if _, err := store.GetConflict(ctx, "missing"); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("missing conflict error = %v", err)
	}
	if _, err := store.ResolveConflict(ctx, memory.ResolveConflictInput{ConflictID: openA, ExpectedConflictRevision: 2, Resolution: memory.ConflictDismiss}); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("stale conflict revision error = %v", err)
	}
	resolved, err := store.ResolveConflict(ctx, memory.ResolveConflictInput{
		ConflictID: openA, ExpectedConflictRevision: 1, Resolution: memory.ConflictDismiss,
	})
	if err != nil || resolved.Status != memory.ConflictDismissed || resolved.Revision != 2 || resolved.Resolution != memory.ConflictDismiss {
		t.Fatalf("dismissed conflict = %+v, err=%v", resolved, err)
	}
	filtered, err := store.ListConflicts(ctx, memory.ConflictQuery{Status: memory.ConflictDismissed, Limit: 5})
	if err != nil || len(filtered) != 1 || filtered[0].ID != openA {
		t.Fatalf("dismissed conflict filter = %+v, err=%v", filtered, err)
	}
	kept, err := store.ResolveConflict(ctx, memory.ResolveConflictInput{
		ConflictID: openB, ExpectedConflictRevision: 1, Resolution: memory.ConflictKeepExisting,
	})
	if err != nil || kept.Status != memory.ConflictResolved || kept.Resolution != memory.ConflictKeepExisting {
		t.Fatalf("kept conflict = %+v, err=%v", kept, err)
	}
	if _, err := store.ResolveConflict(ctx, memory.ResolveConflictInput{ConflictID: openA, ExpectedConflictRevision: 2, Resolution: memory.ConflictKeepExisting}); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("resolved conflict replay error = %v, want conflict", err)
	}
}

func TestResolveConflictAppliesCreateAndTargetedUpdate(t *testing.T) {
	for _, resolution := range []memory.ConflictResolution{memory.ConflictAcceptCandidate, memory.ConflictMerge} {
		t.Run(string(resolution), func(t *testing.T) {
			store := newTransactionTestStore(t)
			ctx := context.Background()
			batch := seedT1CandidateBatch(t, store, 1)
			input := memory.ResolveConflictInput{
				ConflictID: "conflict-apply", ExpectedConflictRevision: 1, Resolution: resolution,
			}
			var expectedItemID memory.ItemID
			if resolution == memory.ConflictMerge {
				target, err := store.Remember(ctx, memory.ManualInput{
					Key: "response-language", Category: memory.CategoryPreference,
					Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
				})
				if err != nil {
					t.Fatal(err)
				}
				expectedItemID = target.ID
				input.ExpectedTargetRevision = target.Revision
				insertTestConflict(t, store, batch.candidateIDs[0], input.ConflictID, string(target.ID), int64(target.Revision), []ConsolidationSourceRef{{
					SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12,
				}}, "ambiguous")
				input.Input = &memory.ManualInput{
					Key: target.Key, Category: target.Category, Scope: target.Scope, Value: json.RawMessage(`"zh"`), Tags: []string{"merged"},
				}
			} else {
				insertTestConflict(t, store, batch.candidateIDs[0], input.ConflictID, "", 0, []ConsolidationSourceRef{{
					SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12,
				}}, "new-fact")
				input.Input = &memory.ManualInput{
					Key: "new-response-language", Category: memory.CategoryPreference,
					Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"fr"`),
				}
			}
			resolved, err := store.ResolveConflict(ctx, input)
			if err != nil {
				t.Fatalf("ResolveConflict(): %v", err)
			}
			if resolved.Status != memory.ConflictResolved || resolved.Revision != 2 {
				t.Fatalf("resolved conflict = %+v", resolved)
			}
			if expectedItemID == "" {
				rows, err := store.Search(ctx, memory.SearchQuery{Text: "", Scope: memory.Scope{Kind: memory.ScopeGlobal}, Limit: 10})
				if err != nil || len(rows) != 1 {
					t.Fatalf("created item search = %+v, err=%v", rows, err)
				}
				expectedItemID = rows[0].ID
			}
			updated, err := store.Get(ctx, expectedItemID)
			wantRevision := memory.Revision(1)
			if resolution == memory.ConflictMerge {
				wantRevision = 2
			}
			if err != nil || updated.Revision != wantRevision {
				t.Fatalf("resolved item = %+v, want revision %d, err=%v", updated, wantRevision, err)
			}
			if resolution == memory.ConflictMerge && (string(updated.Value) != `"zh"` || len(updated.Evidence) != 1 || updated.Evidence[0].Owner != store.ownerID) {
				t.Fatalf("merged item did not preserve value and evidence: %+v", updated)
			}
		})
	}
}

func TestResolveConflictRejectsInvalidTargetAndRevokedEvidence(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	batch := seedT1CandidateBatch(t, store, 1)
	target, err := store.Remember(ctx, memory.ManualInput{
		Key: "stable-target", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"old"`),
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := ConsolidationSourceRef{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12}
	insertTestConflict(t, store, batch.candidateIDs[0], "conflict-target", string(target.ID), int64(target.Revision), []ConsolidationSourceRef{ref}, "ambiguous")
	base := memory.ResolveConflictInput{
		ConflictID: "conflict-target", ExpectedConflictRevision: 1, ExpectedTargetRevision: target.Revision,
		Resolution: memory.ConflictAcceptCandidate,
		Input:      &memory.ManualInput{Key: "different-key", Category: target.Category, Scope: target.Scope, Value: json.RawMessage(`"new"`)},
	}
	if _, err := store.ResolveConflict(ctx, base); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("identity-changing conflict resolution error = %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO memory_revoked_evidence (owner_id, session_id, incarnation, message_id, head_offset, generation) VALUES (?, ?, ?, ?, ?, 1)`, string(store.ownerID), ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset); err != nil {
		t.Fatal(err)
	}
	base.Input.Key = target.Key
	if _, err := store.ResolveConflict(ctx, base); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("revoked evidence conflict resolution error = %v", err)
	}
}

func TestListJobsRetryAndStats(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	first := seedQueuedExtraction(t, store, "job-a", "session-a")
	second := seedQueuedExtraction(t, store, "job-b", "session-b")
	if got, err := store.GetJob(ctx, first.ID); err != nil || got.Status != memory.JobRunning || !got.RetryAt.IsZero() {
		t.Fatalf("GetJob() = %+v, err=%v", got, err)
	}
	if _, err := store.GetJob(ctx, ""); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("empty job ID error = %v", err)
	}
	if _, err := store.GetJob(ctx, "missing"); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("missing job error = %v", err)
	}
	if _, err := store.RetryJob(ctx, first.ID); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("queued job retry error = %v", err)
	}
	if _, err := store.RetryJob(ctx, "missing"); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("missing job retry error = %v", err)
	}
	if _, err := store.RetryJob(ctx, ""); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("empty job retry error = %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_jobs SET status='retry_wait', attempts=1, retry_at=?, usage_tokens=17, reason_code='provider_error' WHERE owner_id=? AND job_id=?`, time.Now().Add(time.Hour).Unix(), string(store.ownerID), first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_jobs SET status='failed', attempts=2, usage_tokens=23 WHERE owner_id=? AND job_id=?`, string(store.ownerID), second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Remember(ctx, memory.ManualInput{
		Key: "stats-item", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "fact",
	}); err != nil {
		t.Fatal(err)
	}
	batch := seedT1CandidateBatch(t, store, 1)
	insertTestConflict(t, store, batch.candidateIDs[0], "stats-conflict", "", 0, nil, "ambiguous")

	all, err := store.ListJobs(ctx, memory.JobQuery{Limit: 10})
	if err != nil || len(all) != 4 {
		t.Fatalf("ListJobs() = %+v, err=%v", all, err)
	}
	filtered, err := store.ListJobs(ctx, memory.JobQuery{Kind: memory.JobExtract, Status: memory.JobRetryWait, AfterID: "job-a", Limit: 10})
	if err != nil || len(filtered) != 0 {
		t.Fatalf("filtered cursor jobs = %+v, err=%v", filtered, err)
	}
	filtered, err = store.ListJobs(ctx, memory.JobQuery{Kind: memory.JobExtract, Status: memory.JobRetryWait, Limit: 10})
	if err != nil || len(filtered) != 1 || filtered[0].ID != first.ID || filtered[0].ReasonCode != "provider_error" {
		t.Fatalf("retry-wait jobs = %+v, err=%v", filtered, err)
	}
	retried, err := store.RetryJob(ctx, first.ID)
	if err != nil || retried.Status != memory.JobRetryWait || !retried.RetryAt.IsZero() {
		t.Fatalf("RetryJob() = %+v, err=%v", retried, err)
	}
	stats, err := store.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stats.CategoryCounts[memory.CategoryKnowledge] != 1 || stats.Backlog != 2 || stats.OpenConflicts != 1 || stats.FailedJobs != 1 || stats.UsageTokens != 50 || stats.OldestBacklog == nil {
		t.Fatalf("Stats() = %+v", stats)
	}
	noRows, err := store.ListJobs(ctx, memory.JobQuery{AfterID: "zzzz", Limit: 5})
	if err != nil || len(noRows) != 0 {
		t.Fatalf("empty filtered jobs = %+v, err=%v", noRows, err)
	}
}

func insertTestConflict(t *testing.T, store *Store, candidateID, conflictID, targetID string, targetRevision int64, refs []ConsolidationSourceRef, reason string) string {
	t.Helper()
	encoded, err := json.Marshal(refs)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Unix()
	_, err = store.db.Exec(`INSERT INTO memory_conflicts (owner_id, conflict_id, candidate_id, target_item_id, expected_revision, source_refs_json, reason_code, status, decision, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'open', '', ?, ?)`, string(store.ownerID), conflictID, candidateID, targetID, targetRevision, encoded, reason, now, now)
	if err != nil {
		t.Fatalf("insert test conflict %q: %v", conflictID, err)
	}
	return conflictID
}

func seedQueuedExtraction(t *testing.T, store *Store, jobID, sessionID string) memory.Job {
	t.Helper()
	ctx := context.Background()
	incarnation := "inc-" + sessionID
	generation, err := store.MarkDirty(ctx, sessionID, incarnation, "branch-a", 10, "explicit")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveExtraction(ctx, ExtractionReservation{
		JobID: jobID, SessionID: sessionID, Incarnation: incarnation, Generation: generation,
		Evidence:    []EvidenceRef{{MessageID: "message-" + sessionID, HeadOffset: 10}},
		MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
	}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	job, err := store.GetJob(ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestManagementStoreOwnerIDAndClosedReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatal(err)
	}
	if store.OwnerID() != "owner-a" {
		t.Fatalf("OwnerID() = %q", store.OwnerID())
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ListJobs(context.Background(), memory.JobQuery{Limit: 1}); err == nil {
		t.Fatal("ListJobs succeeded after close")
	}
	if _, err := store.ListConflicts(context.Background(), memory.ConflictQuery{Limit: 1}); err == nil {
		t.Fatal("ListConflicts succeeded after close")
	}
}
