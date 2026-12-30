package sqlite

import (
	"context"
	"errors"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestQueueExtractionRejectsStaleRevokedAndConflictingRequests(t *testing.T) {
	t.Run("cancelled context and invalid request", func(t *testing.T) {
		store := newTransactionTestStore(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := store.QueueExtraction(ctx, ExtractionQueue{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled queue error = %v", err)
		}
		if err := store.QueueExtraction(context.Background(), ExtractionQueue{}); !errors.Is(err, memory.ErrInvalid) {
			t.Fatalf("invalid queue error = %v", err)
		}
	})

	t.Run("stale generation", func(t *testing.T) {
		store := newTransactionTestStore(t)
		generation, err := store.MarkDirty(context.Background(), "session-stale", "inc-stale", "branch-a", 10, "explicit")
		if err != nil {
			t.Fatal(err)
		}
		generation, err = store.MarkDirty(context.Background(), "session-stale", "inc-stale", "branch-b", 20, "explicit")
		if err != nil {
			t.Fatal(err)
		}
		queue := testExtractionQueue("job-stale", "session-stale", "inc-stale", generation-1, "message-stale")
		if err := store.QueueExtraction(context.Background(), queue); !errors.Is(err, memory.ErrConflict) {
			t.Fatalf("stale generation error = %v", err)
		}
	})

	t.Run("revoked evidence", func(t *testing.T) {
		store := newTransactionTestStore(t)
		generation, err := store.MarkDirty(context.Background(), "session-revoked", "inc-revoked", "branch-a", 10, "explicit")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO memory_revoked_evidence (owner_id, session_id, incarnation, message_id, head_offset, generation) VALUES (?, ?, ?, ?, 10, 1)`, string(store.ownerID), "session-revoked", "inc-revoked", "message-revoked"); err != nil {
			t.Fatal(err)
		}
		if err := store.QueueExtraction(context.Background(), testExtractionQueue("job-revoked", "session-revoked", "inc-revoked", generation, "message-revoked")); !errors.Is(err, ErrEvidenceRevoked) {
			t.Fatalf("revoked evidence queue error = %v", err)
		}
	})

	t.Run("another reservation and reused ID", func(t *testing.T) {
		store := newTransactionTestStore(t)
		ctx := context.Background()
		generation, err := store.MarkDirty(ctx, "session-reserved", "inc-reserved", "branch-a", 10, "explicit")
		if err != nil {
			t.Fatal(err)
		}
		first := testExtractionQueue("job-reserved", "session-reserved", "inc-reserved", generation, "message-reserved")
		if err := store.QueueExtraction(ctx, first); err != nil {
			t.Fatal(err)
		}
		otherReservation := first
		otherReservation.JobID = "job-other"
		if err := store.QueueExtraction(ctx, otherReservation); !errors.Is(err, memory.ErrConflict) {
			t.Fatalf("another reservation error = %v", err)
		}
		secondGeneration, err := store.MarkDirty(ctx, "session-other", "inc-other", "branch-a", 11, "explicit")
		if err != nil {
			t.Fatal(err)
		}
		if err := store.QueueExtraction(ctx, testExtractionQueue(first.JobID, "session-other", "inc-other", secondGeneration, "message-other")); !errors.Is(err, memory.ErrConflict) {
			t.Fatalf("reused job ID error = %v", err)
		}
	})

	t.Run("lost reservation", func(t *testing.T) {
		store := newTransactionTestStore(t)
		ctx := context.Background()
		generation, err := store.MarkDirty(ctx, "session-lost", "inc-lost", "branch-a", 10, "explicit")
		if err != nil {
			t.Fatal(err)
		}
		queue := testExtractionQueue("job-lost", "session-lost", "inc-lost", generation, "message-lost")
		if err := store.QueueExtraction(ctx, queue); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`UPDATE memory_extraction_progress SET reserved_batch_id='' WHERE owner_id=? AND session_id=?`, string(store.ownerID), queue.SessionID); err != nil {
			t.Fatal(err)
		}
		if err := store.QueueExtraction(ctx, queue); !errors.Is(err, memory.ErrConflict) {
			t.Fatalf("lost reservation error = %v", err)
		}
	})
}

func testExtractionQueue(jobID, sessionID, incarnation string, generation int64, messageID string) ExtractionQueue {
	return ExtractionQueue{
		JobID: jobID, SessionID: sessionID, Incarnation: incarnation, Generation: generation,
		Evidence: []EvidenceRef{{MessageID: messageID, HeadOffset: 10}}, MaxAttempts: 2, MaxQueued: 10,
	}
}
