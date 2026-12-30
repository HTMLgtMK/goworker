package session

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const evidenceTestOwner = "owner-evidence-test"

func TestEvidenceReaderUsesOnlyPublishedActiveOriginals(t *testing.T) {
	t.Run("partial publish and compact", func(t *testing.T) {
		fixture := installEvidenceFixture(t, "partial-publish.jsonl", "inc-partial", map[string]bool{
			"m_user_1": true,
		})
		got := readEvidence(t, fixture, "inc-partial", 0)

		assertEvidenceIDs(t, got, "m_user_1")
		if strings.Contains(evidenceContents(got), "unpublished compact") || strings.Contains(evidenceContents(got), "not yet published") {
			t.Fatalf("snapshot includes unpublished message or compact: %q", evidenceContents(got))
		}
		assertEvidenceHeadOffset(t, got, "m_user_1", fixture.firstPublish["m_user_1"])
		assertEvidencePublishedAt(t, got, "m_user_1", fixture.firstPublishAt["m_user_1"])
	})

	t.Run("repeated compact IDs and CloneOf ancestry", func(t *testing.T) {
		fixture := installEvidenceFixture(t, "repeated-compact-clone.jsonl", "inc-compact", map[string]bool{
			"m_user_1": true,
			"m_user_2": true,
		})
		got := readEvidence(t, fixture, "inc-compact", 0)

		assertEvidenceIDs(t, got, "m_user_1", "m_user_2")
		assertEvidenceHeadOffset(t, got, "m_user_1", fixture.firstPublish["m_user_1"])
		assertEvidenceHeadOffset(t, got, "m_user_2", fixture.firstPublish["m_user_2"])
		if strings.Contains(evidenceContents(got), "summary one") || strings.Contains(evidenceContents(got), "clone") {
			t.Fatalf("snapshot includes compact summary or cloned content: %q", evidenceContents(got))
		}
		if countEvidenceID(got, "m_user_2") != 1 {
			t.Fatalf("CloneOf or repeated compact duplicated original evidence: %+v", got.Originals)
		}
		if !containsString(evidenceLineage(got, "m_user_2"), "m_user_2_clone_2") || !containsString(evidenceLineage(got, "m_user_2"), "m_user_2_clone_3") {
			t.Fatalf("original lineage does not identify the CloneOf chain: %+v", got.Originals)
		}
	})
}

func TestEvidenceReaderReactivatesOriginalBelowCursor(t *testing.T) {
	fixture := installEvidenceFixture(t, "lower-seq-reactivation.jsonl", "inc-branch", map[string]bool{
		"m_user_1": true,
		"m_user_2": true,
		"m_user_3": true,
	})
	cursor := fixture.headOffsets["m_user_2"]
	got := readEvidence(t, fixture, "inc-branch", cursor)

	assertEvidenceIDs(t, got, "m_user_1", "m_user_3")
	assertEvidenceHeadOffset(t, got, "m_user_1", fixture.firstPublish["m_user_1"])
	assertEvidenceHeadOffset(t, got, "m_user_3", fixture.firstPublish["m_user_3"])
}

func TestEvidenceReaderUnavailableSourceIsAnError(t *testing.T) {
	fixture := installEvidenceFixture(t, "delete-close.jsonl", "inc-unavailable", map[string]bool{"m_user_1": true})
	if err := os.Remove(fixture.dataPath); err != nil {
		t.Fatalf("remove source: %v", err)
	}

	_, err := NewEvidenceReader(fixture.repo).Read(context.Background(), evidenceRequest(fixture.sessionID, "inc-unavailable", 0, fixture.latestHeadOffset))
	if err == nil {
		t.Fatal("Read returned an empty snapshot for an unavailable source")
	}
}

func TestEvidenceReaderRequiresExistingStoreLock(t *testing.T) {
	fixture := installEvidenceFixture(t, "delete-close.jsonl", "inc-lock", map[string]bool{"m_user_1": true})
	if err := os.Remove(filepath.Join(filepath.Dir(fixture.dataPath), "lock")); err != nil {
		t.Fatalf("remove store lock: %v", err)
	}

	_, err := NewEvidenceReader(fixture.repo).Read(context.Background(), evidenceRequest(fixture.sessionID, "inc-lock", 0, fixture.latestHeadOffset))
	if !errors.Is(err, ErrStoreLocked) {
		t.Fatalf("Read without store lock error = %v, want ErrStoreLocked", err)
	}
}

func TestEvidenceReaderClosePreservesEvidenceButDeleteRemovesIt(t *testing.T) {
	fixture := installEvidenceFixture(t, "delete-close.jsonl", "inc-lifecycle", map[string]bool{"m_user_1": true})
	store, err := fixture.repo.Open(fixture.sessionID)
	if err != nil {
		t.Fatalf("open source store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close source store: %v", err)
	}
	if err := fixture.repo.CloseSession(fixture.sessionID); err != nil {
		t.Fatalf("evict closed source store: %v", err)
	}

	got := readEvidence(t, fixture, "inc-lifecycle", 0)
	assertEvidenceIDs(t, got, "m_user_1")

	if err := fixture.repo.Delete(context.Background(), fixture.sessionID); err != nil {
		t.Fatalf("delete source: %v", err)
	}
	_, err = NewEvidenceReader(fixture.repo).Read(context.Background(), evidenceRequest(fixture.sessionID, "inc-lifecycle", 0, fixture.latestHeadOffset))
	if !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("Read after delete error = %v, want ErrSessionNotFound", err)
	}
}

func TestEvidenceReaderRejectsStaleRequestIncarnationAfterRecreation(t *testing.T) {
	fixture := installEvidenceFixture(t, "old-incarnation.jsonl", "incarnation-1", map[string]bool{"m_user_1": true})
	sidecar := filepath.Join(filepath.Dir(fixture.dataPath), evidenceIncarnationFile)
	if err := os.WriteFile(sidecar, []byte("incarnation-2\n"), 0o600); err != nil {
		t.Fatalf("replace recreated session incarnation: %v", err)
	}

	_, err := NewEvidenceReader(fixture.repo).Read(context.Background(), evidenceRequest(fixture.sessionID, "incarnation-1", 0, fixture.latestHeadOffset))
	if err == nil {
		t.Fatal("Read accepted a stale request incarnation after session recreation")
	}
}

func TestEvidenceReaderRejectsInvalidIncarnationSidecar(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, string)
	}{
		{
			name: "oversized",
			setup: func(t *testing.T, path string) {
				if err := os.WriteFile(path, []byte(strings.Repeat("x", 130)+"\n"), 0o600); err != nil {
					t.Fatalf("write oversized incarnation: %v", err)
				}
			},
		},
		{
			name: "not private",
			setup: func(t *testing.T, path string) {
				if err := os.Chmod(path, 0o644); err != nil {
					t.Fatalf("make incarnation non-private: %v", err)
				}
			},
		},
		{
			name: "symlink",
			setup: func(t *testing.T, path string) {
				target := filepath.Join(t.TempDir(), "incarnation")
				if err := os.WriteFile(target, []byte("incarnation-1\n"), 0o600); err != nil {
					t.Fatalf("write symlink target: %v", err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatalf("remove incarnation: %v", err)
				}
				if err := os.Symlink(target, path); err != nil {
					t.Fatalf("replace incarnation with symlink: %v", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := installEvidenceFixture(t, "old-incarnation.jsonl", "incarnation-1", map[string]bool{"m_user_1": true})
			tc.setup(t, filepath.Join(filepath.Dir(fixture.dataPath), evidenceIncarnationFile))
			_, err := NewEvidenceReader(fixture.repo).Read(context.Background(), evidenceRequest(fixture.sessionID, "incarnation-1", 0, fixture.latestHeadOffset))
			if err == nil {
				t.Fatal("Read accepted an invalid incarnation sidecar")
			}
		})
	}
}

func TestEvidenceReaderDoesNotReuseEvidenceAcrossIncarnations(t *testing.T) {
	oldFixture := installEvidenceFixture(t, "old-incarnation.jsonl", "incarnation-1", map[string]bool{"m_user_1": true})
	newFixture := installEvidenceFixture(t, "new-incarnation.jsonl", "incarnation-2", map[string]bool{"m_user_1": true})
	if oldFixture.sessionID != newFixture.sessionID {
		t.Fatalf("fixture session IDs differ: %q vs %q", oldFixture.sessionID, newFixture.sessionID)
	}

	oldSnapshot := readEvidence(t, oldFixture, "incarnation-1", 0)
	newSnapshot := readEvidence(t, newFixture, "incarnation-2", 0)
	assertEvidenceIDs(t, oldSnapshot, "m_user_1")
	assertEvidenceIDs(t, newSnapshot, "m_user_1")
	if oldSnapshot.Originals[0].Ref.IncarnationID == newSnapshot.Originals[0].Ref.IncarnationID {
		t.Fatalf("same message ID reused evidence across incarnations: old=%+v new=%+v", oldSnapshot.Originals[0].Ref, newSnapshot.Originals[0].Ref)
	}

	old, err := NewEvidenceReader(newFixture.repo).Read(context.Background(), evidenceRequest(newFixture.sessionID, "incarnation-1", 0, newFixture.latestHeadOffset))
	if err == nil && len(old.Originals) != 0 {
		t.Fatalf("old incarnation resolved to recreated source: %+v", old.Originals)
	}
}

type evidenceTestFixture struct {
	repo             *Repository
	sessionID        string
	dataPath         string
	headOffsets      map[string]int64
	firstPublish     map[string]int64
	firstPublishAt   map[string]time.Time
	latestHeadOffset int64
}

func installEvidenceFixture(t *testing.T, name, incarnation string, eligible map[string]bool) evidenceTestFixture {
	t.Helper()
	path := filepath.Join("testdata", name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}

	var records []Record
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var rec Record
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal fixture %s: %v", name, err)
		}
		if rec.Msg != nil {
			rec.Evidence = &EvidenceProvenance{
				OwnerID: evidenceTestOwner, IncarnationID: incarnation,
				Source: "trusted-test", Eligible: eligible[rec.Msg.ID],
			}
		}
		records = append(records, rec)
	}

	sessionID := ""
	for _, rec := range records {
		if rec.Meta != nil {
			sessionID = rec.Meta.SessionID
			break
		}
	}
	if sessionID == "" {
		t.Fatalf("fixture %s has no session metadata", name)
	}

	root := t.TempDir()
	sessionDir := filepath.Join(root, sessionID)
	if err := os.MkdirAll(sessionDir, 0o700); err != nil {
		t.Fatalf("create session fixture directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sessionDir, "lock"), nil, 0o600); err != nil {
		t.Fatalf("create session fixture lock: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sessionDir, evidenceIncarnationFile), []byte(incarnation+"\n"), 0o600); err != nil {
		t.Fatalf("create session fixture incarnation: %v", err)
	}
	dataPath := filepath.Join(sessionDir, newDataFileName(sessionDir))
	file, err := os.OpenFile(dataPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("create session fixture: %v", err)
	}

	headOffsets := make(map[string]int64)
	firstPublish := make(map[string]int64)
	firstPublishAt := make(map[string]time.Time)
	var latestHeadOffset int64
	var offset int64
	for _, rec := range records {
		line, err := json.Marshal(rec)
		if err != nil {
			file.Close()
			t.Fatalf("marshal fixture record: %v", err)
		}
		if _, err := file.Write(append(line, '\n')); err != nil {
			file.Close()
			t.Fatalf("write fixture record: %v", err)
		}
		offset += int64(len(line) + 1)
		if rec.Kind == kindHead && rec.Head != nil {
			latestHeadOffset = offset
			headOffsets[rec.Head.Tail] = offset
			if rec.Head.Tail != "" && eligible[rec.Head.Tail] && firstPublish[rec.Head.Tail] == 0 {
				firstPublish[rec.Head.Tail] = offset
				firstPublishAt[rec.Head.Tail] = rec.Head.CreatedAt
			}
		}
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close session fixture: %v", err)
	}

	repo, err := OpenRepository(root)
	if err != nil {
		t.Fatalf("open fixture repository: %v", err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	return evidenceTestFixture{
		repo: repo, sessionID: sessionID, dataPath: dataPath,
		headOffsets: headOffsets, firstPublish: firstPublish, firstPublishAt: firstPublishAt,
		latestHeadOffset: latestHeadOffset,
	}
}

func evidenceRequest(sessionID, incarnation string, afterHeadOffset, throughHeadOffset int64) EvidenceRequest {
	return EvidenceRequest{
		OwnerID: evidenceTestOwner, SessionID: sessionID, IncarnationID: incarnation,
		AfterHeadOffset: afterHeadOffset, ThroughHeadOffset: throughHeadOffset, Limit: 100,
	}
}

func readEvidence(t *testing.T, fixture evidenceTestFixture, incarnation string, afterHeadOffset int64) EvidenceSnapshot {
	t.Helper()
	got, err := NewEvidenceReader(fixture.repo).Read(context.Background(), evidenceRequest(
		fixture.sessionID, incarnation, afterHeadOffset, fixture.latestHeadOffset,
	))
	if err != nil {
		t.Fatalf("Read evidence: %v", err)
	}
	return got
}

func assertEvidenceIDs(t *testing.T, got EvidenceSnapshot, want ...string) {
	t.Helper()
	if len(got.Originals) != len(want) {
		t.Fatalf("original IDs = %v, want %v", evidenceIDs(got), want)
	}
	for i, expected := range want {
		if got.Originals[i].Ref.MessageID != expected {
			t.Fatalf("original IDs = %v, want %v", evidenceIDs(got), want)
		}
	}
}

func assertEvidenceHeadOffset(t *testing.T, got EvidenceSnapshot, messageID string, want int64) {
	t.Helper()
	for _, original := range got.Originals {
		if original.Ref.MessageID == messageID {
			if original.Ref.HeadOffset != want {
				t.Fatalf("%s first-publish head offset = %d, want %d", messageID, original.Ref.HeadOffset, want)
			}
			return
		}
	}
	t.Fatalf("original %s not found in snapshot: %v", messageID, evidenceIDs(got))
}

func assertEvidencePublishedAt(t *testing.T, got EvidenceSnapshot, messageID string, want time.Time) {
	t.Helper()
	for _, original := range got.Originals {
		if original.Ref.MessageID == messageID {
			if !original.Ref.PublishedAt.Equal(want) {
				t.Fatalf("%s published at = %s, want %s", messageID, original.Ref.PublishedAt, want)
			}
			return
		}
	}
	t.Fatalf("original %s not found in snapshot: %v", messageID, evidenceIDs(got))
}

func evidenceIDs(got EvidenceSnapshot) []string {
	ids := make([]string, 0, len(got.Originals))
	for _, original := range got.Originals {
		ids = append(ids, original.Ref.MessageID)
	}
	return ids
}

func evidenceContents(got EvidenceSnapshot) string {
	var contents []string
	for _, original := range got.Originals {
		contents = append(contents, original.Message.Content)
	}
	return strings.Join(contents, "\n")
}

func countEvidenceID(got EvidenceSnapshot, messageID string) int {
	count := 0
	for _, original := range got.Originals {
		if original.Ref.MessageID == messageID {
			count++
		}
	}
	return count
}

func evidenceLineage(got EvidenceSnapshot, messageID string) []string {
	for _, original := range got.Originals {
		if original.Ref.MessageID == messageID {
			return original.Lineage
		}
	}
	return nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
