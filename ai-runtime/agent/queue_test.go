package agent

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/session"
)

func submitQueue(t *testing.T, m *SessionManager, sid string, req RunRequest) RunHandle {
	t.Helper()
	h, err := m.StartRun(sid, req, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestSessionQueueFIFOAndJournalIsolation(t *testing.T) {
	m := NewSessionManager(WithRunLimits(2, 8))
	defer m.Close()
	release, started := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	fx := newEventRunRuntime(t, m, &gatedProvider{replies: []string{"first answer", "last answer"}, starts: []chan struct{}{started}, release: []chan struct{}{release}})
	rt := m.Get(fx.sessionID)
	first := submitQueue(t, m, fx.sessionID, RunRequest{Input: core.TextInput("first")})
	waitStarted(t, started)
	cancelMe := submitQueue(t, m, fx.sessionID, RunRequest{Input: core.TextInput("cancel me")})
	last := submitQueue(t, m, fx.sessionID, RunRequest{Input: core.TextInput("last")})
	if !reflect.DeepEqual(rt.PendingRuns(), []string{cancelMe.RunID, last.RunID}) {
		t.Fatal(rt.PendingRuns())
	}
	if state, ok := fx.journal.LastRunState(last.RunID); !ok || state.State != "queued" {
		t.Fatalf("queued acceptance not durable: %+v", state)
	}
	if err := rt.Archive(nil); !errors.Is(err, ErrRunActive) {
		t.Fatal(err)
	}
	if err := rt.Retire(); !errors.Is(err, ErrRunActive) {
		t.Fatal(err)
	}
	// A queue admission must not switch the implicit event scope of the active head.
	if err := rt.Hub().Publish(IngressEvent{Type: session.EventRunStateChanged, Payload: json.RawMessage(`{"test":"implicit"}`)}); err != nil {
		t.Fatal(err)
	}
	if err := m.CancelRun(fx.sessionID, cancelMe.RunID); err != nil {
		t.Fatal(err)
	}
	waitCancelled(t, cancelMe)
	if rt.Active().ID != first.RunID || last.State() != RunQueued {
		t.Fatal("cancel affected other runs")
	}
	// A different session executes while the first session is blocked.
	_, _, _ = newSupRuntime(t, m, "independent", "independent", false)
	other := submitQueue(t, m, "independent", RunRequest{Input: core.TextInput("parallel")})
	waitHandle(t, other)
	if len(rt.Session().Conversation()) != 0 {
		t.Fatal("queued input contaminated history")
	}
	once.Do(func() { close(release) })
	waitHandle(t, first)
	waitHandle(t, last)
	if rt.Active() != nil || len(rt.PendingRuns()) != 0 || len(m.pending) != 0 {
		t.Fatal("queue did not drain")
	}
	var actual []string
	for _, msg := range rt.Session().Conversation() {
		if msg.Role == "user" {
			actual = append(actual, msg.Content)
		}
	}
	if !reflect.DeepEqual(actual, []string{"first", "last"}) {
		t.Fatalf("history %v", actual)
	}
	records, err := fx.journal.ReadEvents(0)
	if err != nil {
		t.Fatal(err)
	}
	var startedIDs []string
	var implicit, cancelled bool
	var seq uint64
	for _, record := range records {
		if record.Seq <= seq {
			t.Fatal("event cursor not monotonic")
		}
		seq = record.Seq
		if record.Type == session.EventRunStarted {
			startedIDs = append(startedIDs, record.RunID)
		}
		if string(record.Payload) == `{"test":"implicit"}` {
			implicit = record.RunID == first.RunID
		}
		if record.Type == session.EventRunFinished && record.RunID == cancelMe.RunID {
			assertEventPayload(t, &record, map[string]any{"state": "cancelled", "started": false})
			cancelled = true
		}
	}
	if !reflect.DeepEqual(startedIDs, []string{first.RunID, last.RunID}) || !implicit || !cancelled {
		t.Fatalf("events started=%v scope=%v cancelled=%v", startedIDs, implicit, cancelled)
	}
	assertEventBeforeTerminalState(t, fx, cancelMe.RunID, session.EventRunFinished, "cancelled")
}

func TestSessionQueueExpiryReleasesCapacity(t *testing.T) {
	m := NewSessionManager(WithRunLimits(1, 2), WithSessionQueueLimit(1))
	defer m.Close()
	_, started, release := newSupRuntime(t, m, "exp", "answer", true)
	var once sync.Once
	defer once.Do(func() { close(release) })
	head := submitQueue(t, m, "exp", RunRequest{Input: core.TextInput("head")})
	waitStarted(t, started)
	expired := submitQueue(t, m, "exp", RunRequest{Input: core.TextInput("expire"), QueueDeadline: time.Now().Add(150 * time.Millisecond)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := expired.Wait(ctx)
	if err != nil || res.State != RunCancelled || !errors.Is(res.Err, ErrQueueExpired) || expired.HasStarted() {
		t.Fatalf("expired %+v %v", res, err)
	}
	if len(m.pending) != 0 || len(m.Get("exp").PendingRuns()) != 0 {
		t.Fatal("expired follower leaked capacity")
	}
	next := submitQueue(t, m, "exp", RunRequest{Input: core.TextInput("next")})
	once.Do(func() { close(release) })
	waitHandle(t, head)
	waitHandle(t, next)
}

func TestSessionQueueReadOnlyRevalidationAndRecovery(t *testing.T) {
	m := NewSessionManager()
	defer m.Close()
	_, started, release := newSupRuntime(t, m, "check", "answer", true)
	var once sync.Once
	defer once.Do(func() { close(release) })
	first := submitQueue(t, m, "check", RunRequest{Input: core.TextInput("first")})
	waitStarted(t, started)
	rejected := submitQueue(t, m, "check", RunRequest{Input: core.TextInput("rejected"), ValidateStart: func() error { return errors.New("workspace changed") }})
	last := submitQueue(t, m, "check", RunRequest{Input: core.TextInput("last")})
	once.Do(func() { close(release) })
	waitHandle(t, first)
	res, err := rejected.Wait(t.Context())
	if err != nil || res.State != RunFailed || rejected.HasStarted() {
		t.Fatalf("validation %+v %v", res, err)
	}
	waitHandle(t, last)
}

func TestSessionQueueCloseDrainsAcceptedFollowers(t *testing.T) {
	m := NewSessionManager()
	_, started, release := newSupRuntime(t, m, "close", "answer", true)
	var once sync.Once
	defer once.Do(func() { close(release) })
	head := submitQueue(t, m, "close", RunRequest{Input: core.TextInput("head")})
	waitStarted(t, started)
	follower := submitQueue(t, m, "close", RunRequest{Input: core.TextInput("follower")})
	rt := m.Get("close")
	done := make(chan struct{})
	go func() { m.Close(); close(done) }()
	<-m.contextOf().Done()
	once.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close failed to drain")
	}
	waitCancelled(t, head)
	waitCancelled(t, follower)
	if follower.HasStarted() || len(m.pending) != 0 || rt.Active() != nil {
		t.Fatal("queued work started/leaked on shutdown")
	}
}

type queueTimeoutProvider struct {
	firstStarted  chan struct{}
	releaseFirst  chan struct{}
	secondStarted chan struct{}
	calls         int
}

func (*queueTimeoutProvider) Name() string  { return "queue-timeout" }
func (*queueTimeoutProvider) Model() string { return "test" }
func (*queueTimeoutProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}
func (p *queueTimeoutProvider) Chat(ctx context.Context, _ *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls++
	if p.calls == 1 {
		close(p.firstStarted)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.releaseFirst:
		}
		return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "first answer"}}}}, nil
	}
	close(p.secondStarted)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestSessionQueueExecutionTimeoutBeginsAfterStart(t *testing.T) {
	m := NewSessionManager()
	defer m.Close()
	pv := &queueTimeoutProvider{firstStarted: make(chan struct{}), releaseFirst: make(chan struct{}), secondStarted: make(chan struct{})}
	rt := NewSessionRuntime("timeout", newFakeStoreSession(&fakeConversationStore{}, nil, pv))
	if err := m.Register(rt); err != nil {
		t.Fatal(err)
	}
	first := submitQueue(t, m, rt.ID, RunRequest{Input: core.TextInput("first")})
	waitStarted(t, pv.firstStarted)
	const executionTimeout = 80 * time.Millisecond
	second := submitQueue(t, m, rt.ID, RunRequest{Input: core.TextInput("second"), QueueDeadline: time.Now().Add(5 * time.Second), ExecutionTimeout: executionTimeout})
	// Elapse more than the execution timeout while the predecessor is still running.
	select {
	case <-second.run.Done():
		t.Fatal("execution timeout consumed in queue")
	case <-time.After(2 * executionTimeout):
	}
	close(pv.releaseFirst)
	waitHandle(t, first)
	waitStarted(t, pv.secondStarted)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := second.Wait(ctx)
	if err != nil || result.State != RunCancelled || !errors.Is(result.Err, context.DeadlineExceeded) {
		t.Fatalf("timeout %+v %v", result, err)
	}
}

func TestSessionQueueJournalRejectDoesNotDisplaceHead(t *testing.T) {
	m := NewSessionManager(WithRunLimits(1, 1))
	defer m.Close()
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	journal := &stubRunJournal{}
	rt := NewSessionRuntime("journal-follower", newJournaledSessionWithProvider(&fakeConversationStore{}, journal,
		&gatedProvider{replies: []string{"one", "two"}, starts: []chan struct{}{started}, release: []chan struct{}{release}}))
	if err := m.Register(rt); err != nil {
		t.Fatal(err)
	}
	head := submitQueue(t, m, rt.ID, RunRequest{Input: core.TextInput("first")})
	waitStarted(t, started)
	cause := errors.New("disk failure")
	journal.mu.Lock()
	journal.appendErr = cause
	journal.mu.Unlock()
	h, err := m.StartRun(rt.ID, RunRequest{Input: core.TextInput("reject")}, RunCallbacks{})
	if h.RunID != "" || !errors.Is(err, ErrRunJournalWrite) || !errors.Is(err, cause) {
		t.Fatalf("rejected %v %v", h, err)
	}
	if rt.Active().ID != head.RunID || len(rt.PendingRuns()) != 0 || len(m.pending) != 0 {
		t.Fatal("rejected follower damaged head or leaked slot")
	}
	journal.mu.Lock()
	journal.appendErr = nil
	journal.mu.Unlock()
	next := submitQueue(t, m, rt.ID, RunRequest{Input: core.TextInput("next")})
	once.Do(func() { close(release) })
	waitHandle(t, head)
	waitHandle(t, next)
}

func TestSessionQueueReplacementDrainsOldRuntime(t *testing.T) {
	m := NewSessionManager()
	defer m.Close()
	_, started, release := newSupRuntime(t, m, "replace", "answer", true)
	var once sync.Once
	defer once.Do(func() { close(release) })
	old := m.Get("replace")
	head := submitQueue(t, m, old.ID, RunRequest{Input: core.TextInput("current")})
	waitStarted(t, started)
	follower := submitQueue(t, m, old.ID, RunRequest{Input: core.TextInput("old waiting")})
	next := NewSessionRuntime(old.ID, newFakeStoreSession(&fakeConversationStore{}, nil, &gatedProvider{}))
	if err := m.Replace(old, next); err != nil {
		t.Fatal(err)
	}
	if active := old.RetireForReplacement(); active == nil || active.ID != head.RunID {
		t.Fatal("lost old head")
	}
	drained := old.DrainDone()
	select {
	case <-drained:
		t.Fatal("drained too soon")
	default:
	}
	fresh := submitQueue(t, m, next.ID, RunRequest{Input: core.TextInput("fresh runtime")})
	waitHandle(t, fresh)
	once.Do(func() { close(release) })
	waitHandle(t, head)
	waitCancelled(t, follower)
	if follower.HasStarted() {
		t.Fatal("stale queued run executed")
	}
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("old queue did not drain")
	}
}
