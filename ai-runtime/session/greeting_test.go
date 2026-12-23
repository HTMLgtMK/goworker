package session

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestGreetingRecordAndHistoryIsolation(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	want := GreetingState{Text: "Welcome back", Suggestions: []string{"Continue project"}, GeneratedAt: time.Now().UTC().Truncate(time.Second), Source: "llm_greeting_api"}
	if st.Greeting() != nil {
		t.Fatal("new session has greeting")
	}
	if err := st.AppendGreeting(want); err != nil {
		t.Fatal(err)
	}
	if err := st.AppendGreeting(want); err == nil {
		t.Fatal("allowed duplicate greeting")
	}
	snapshot := st.Greeting()
	snapshot.Suggestions[0] = "mutated"
	if got := st.Greeting(); !reflect.DeepEqual(got, &want) {
		t.Fatalf("greeting = %+v", got)
	}
	if len(st.ActiveView()) != 0 || len(st.OriginalMessages()) != 0 || len(st.PendingAfterCursor()) != 0 || st.Head() != "" {
		t.Fatal("greeting polluted conversation")
	}
	ms := msgs("user", "first prompt", "assistant", "first answer", "user", "follow up")
	if _, err := st.Commit(ms); err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(ms[0].MsgID, ms[1].MsgID, "summary"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetHead(ms[0].MsgID); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := st.Greeting(); !reflect.DeepEqual(got, &want) {
		t.Fatalf("reopened: %+v", got)
	}
	if err := st.MarkArchived(); err != nil {
		t.Fatal(err)
	}
	if err := st.AppendGreeting(want); err == nil {
		t.Fatal("allowed archived greeting write")
	}
	if got := st.Greeting(); !reflect.DeepEqual(got, &want) {
		t.Fatalf("archived: %+v", got)
	}
}

func TestGreetingJSONLFormat(t *testing.T) {
	at := time.Date(2026, 12, 23, 2, 0, 0, 0, time.UTC)
	rec := Record{Kind: kindGreeting, Greeting: &GreetingState{Text: "Hello", Suggestions: []string{"Next"}, GeneratedAt: at, Source: "llm_greeting_api"}}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Record
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Kind != kindGreeting || !reflect.DeepEqual(decoded.Greeting, rec.Greeting) || !decoded.Created().Equal(at) || decoded.NodeID() != "" {
		t.Fatalf("record roundtrip: %s", data)
	}
}

func TestGreetingOnlySessionRemainsEmpty(t *testing.T) {
	repo, err := OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st, err := repo.Create(context.Background(), CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	id := st.SessionID()
	if err := st.AppendGreeting(GreetingState{Text: "Hello", GeneratedAt: time.Now(), Source: "fallback"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.CloseSession(id); err != nil {
		t.Fatal(err)
	}
	deleted, err := repo.DeleteIfEmpty(context.Background(), id)
	if err != nil || !deleted {
		t.Fatalf("greeting only cleanup = %v, %v", deleted, err)
	}
}

// An uncertain append is not equivalent to an ordinary optional greeting failure:
// it fail-closes all subsequent session writes.
func TestGreetingAppendFailurePoisonsStoreWhenRollbackFails(t *testing.T) {
	st := openStore(t)
	st.syncAppend = func() error {
		if err := st.file.Close(); err != nil {
			return err
		}
		return errors.New("injected sync failure")
	}
	err := st.AppendGreeting(GreetingState{Text: "Hello", GeneratedAt: time.Now(), Source: "fallback"})
	if !errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("AppendGreeting error = %v, want ErrStorePoisoned", err)
	}
	if _, err := st.SecurityStateChecked(); !errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("security state error = %v, want ErrStorePoisoned", err)
	}
	if _, err := st.Commit(msgs("user", "first prompt")); !errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("Commit error = %v, want ErrStorePoisoned", err)
	}
}

func TestGreetingRecoverableAppendFailureKeepsStoreUsable(t *testing.T) {
	st := openStore(t)
	st.syncAppend = func() error { return errors.New("injected sync failure") }
	err := st.AppendGreeting(GreetingState{Text: "Hello", GeneratedAt: time.Now(), Source: "fallback"})
	if err == nil || errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("AppendGreeting error = %v, want recoverable append failure", err)
	}
	st.syncAppend = nil
	if st.Greeting() != nil {
		t.Fatal("failed greeting was published")
	}
	if _, err := st.Commit(msgs("user", "first prompt")); err != nil {
		t.Fatalf("first real prompt blocked by optional greeting: %v", err)
	}
}
