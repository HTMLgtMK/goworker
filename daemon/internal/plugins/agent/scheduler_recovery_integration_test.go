//go:build unix

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

// journalCrashExecutor captures the actual durable scheduler snapshot on the
// dispatch side of Submit, then delegates admission to the real AgentPlugin.
// The returned RunID belongs to a real managed, journaled Run. Keeping that
// snapshot simulates a process loss between Run admission and linkage commit.
type journalCrashExecutor struct {
	*AgentPlugin
	statePath string
	captured  chan journalCrashBoundary
	submits   atomic.Int32
	recovers  atomic.Int32
}

type journalCrashBoundary struct {
	snapshot []byte
	runID    string
}

func (e *journalCrashExecutor) Submit(ctx context.Context, occurrence scheduler.Execution) (scheduler.RunHandle, error) {
	e.submits.Add(1)
	var snapshot []byte
	if e.captured != nil {
		var err error
		snapshot, err = os.ReadFile(e.statePath)
		if err != nil {
			return nil, fmt.Errorf("capture dispatching snapshot: %w", err)
		}
	}
	h, err := e.AgentPlugin.Submit(ctx, occurrence)
	if err == nil && e.captured != nil {
		e.captured <- journalCrashBoundary{snapshot: snapshot, runID: h.ID()}
	}
	return h, err
}

func (e *journalCrashExecutor) Recover(ctx context.Context, occurrence scheduler.Execution) (string, scheduler.RunResult, error) {
	e.recovers.Add(1)
	return e.AgentPlugin.Recover(ctx, occurrence)
}

// Count both provider entry points, including any unexpected replay attempts.
type recoveryGateProvider struct {
	*gatedProvider
	calls atomic.Int32
}

func (p *recoveryGateProvider) Chat(ctx context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls.Add(1)
	return p.gatedProvider.Chat(ctx, req)
}

func (p *recoveryGateProvider) ChatStream(ctx context.Context, req *core.ChatRequest) (<-chan core.Token, error) {
	p.calls.Add(1)
	return p.gatedProvider.ChatStream(ctx, req)
}

func TestSchedulerRecoversRealDurableAdmissionWithoutLinkage(t *testing.T) {
	for _, tc := range []struct {
		name               string
		crashDuringRun     bool
		wantExecutionState scheduler.State
	}{
		{name: "terminal run", wantExecutionState: scheduler.Completed},
		{name: "running run", crashDuringRun: true, wantExecutionState: scheduler.Interrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			gate := &recoveryGateProvider{
				gatedProvider: &gatedProvider{started: make(chan struct{}), release: make(chan struct{})},
			}
			p := newPersistedPlugin(t, gate)
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(gate.release) }) }
			defer release()

			dir := t.TempDir()
			statePath := filepath.Join(dir, "state.json")
			executor := &journalCrashExecutor{
				AgentPlugin: p,
				statePath:   statePath,
				captured:    make(chan journalCrashBoundary, 1),
			}
			s := scheduler.New(dir, executor, p.SchedulerUpdated)
			p.SetScheduler(s)
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()

			sid := p.CurrentSessionID()
			v, err := s.Create(ctx, scheduler.Definition{
				Name: "recovery probe", SessionID: sid, Prompt: "scheduled recovery probe",
				Trigger: scheduler.Trigger{Type: "once", At: time.Now().Add(time.Hour)},
			})
			if err != nil {
				t.Fatal(err)
			}
			first, err := s.RunNow(sid, v.ID, "recover-this-execution")
			if err != nil {
				t.Fatal(err)
			}
			var boundary journalCrashBoundary
			select {
			case boundary = <-executor.captured:
			case <-ctx.Done():
				t.Fatal("did not observe admission at crash boundary")
			}
			if boundary.runID == "" {
				t.Fatal("missing managed RunID")
			}
			var crashState struct {
				Executions map[string]scheduler.Execution `json:"executions"`
			}
			if err := json.Unmarshal(boundary.snapshot, &crashState); err != nil {
				t.Fatal(err)
			}
			dispatching := crashState.Executions[first.ID]
			if dispatching.ID != first.ID || dispatching.ScheduleID != v.ID || dispatching.SessionID != sid ||
				dispatching.State != scheduler.Dispatching || dispatching.RunID != "" {
				t.Fatalf("captured wrong crash boundary: %+v", dispatching)
			}

			select {
			case <-gate.started:
			case <-ctx.Done():
				t.Fatal("real Run never reached provider")
			}
			root := p.cfg.Session.Dir
			journalDir := filepath.Join(root, sid, "runs")
			journalPath := filepath.Join(journalDir, boundary.runID+".jsonl")
			sessionPath := filepath.Join(root, sid, sid+".jsonl")
			var interruptedJournal, interruptedSession []byte
			if tc.crashDuringRun {
				// The provider is blocked inside the Run. Capture the real durable
				// nonterminal journal and Session at this instant, without synthetic
				// records. Later restore those bytes after orderly teardown releases
				// the repository and scheduler locks.
				interruptedJournal, err = os.ReadFile(journalPath)
				if err != nil {
					t.Fatal(err)
				}
				interruptedSession, err = os.ReadFile(sessionPath)
				if err != nil {
					t.Fatal(err)
				}
				assertSchedulerJournalCorrelation(t, journalPath, sid, v.ID, first.ID, boundary.runID, "running")
			}
			release()
			for {
				executions, err := s.Executions(sid, v.ID)
				if err != nil {
					t.Fatal(err)
				}
				if len(executions) == 1 && executions[0].State == scheduler.Completed {
					if executions[0].ID != first.ID || executions[0].RunID != boundary.runID {
						t.Fatalf("unexpected completed occurrence: %+v", executions[0])
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("real Run did not complete")
				case <-time.After(5 * time.Millisecond):
				}
			}
			if err = s.Stop(); err != nil {
				t.Fatal(err)
			}
			if executor.submits.Load() != 1 || gate.calls.Load() == 0 {
				t.Fatal("first host did not submit one real Run")
			}
			if err = p.Stop(); err != nil {
				t.Fatal(err)
			}
			assertSchedulerJournalCorrelation(t, journalPath, sid, v.ID, first.ID, boundary.runID, "completed")

			// Restore the exact durable state at the selected crash window. The
			// terminal case keeps the actual completed Agent journal; the
			// nonterminal case restores the earlier running journal + Session.
			if err = os.WriteFile(statePath, boundary.snapshot, 0600); err != nil {
				t.Fatal(err)
			}
			if tc.crashDuringRun {
				if err = os.WriteFile(journalPath, interruptedJournal, 0600); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(sessionPath, interruptedSession, 0600); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(journalPath)
			if err != nil {
				t.Fatal(err)
			}

			// Brand-new plugin, manager, scheduler and provider using the same
			// persisted session repository. Recovery must use correlation, not
			// in-process run handles, an idempotency cache or the model.
			cfg := runtimeconfig.Default()
			cfg.Session.Dir = root
			cfg.Session.Enabled = true
			cfg.Memory.Enabled = false
			restarted := NewPlugin(cfg, runtimeconfig.Paths{})
			if err := restarted.Init(initHub(cfg)); err != nil {
				t.Fatal(err)
			}
			defer restarted.Stop()

			restartedGate := &recoveryGateProvider{
				gatedProvider: &gatedProvider{started: make(chan struct{}), release: make(chan struct{})},
			}
			close(restartedGate.release)
			restarted.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return restartedGate, nil }
			restarted.deps.TitleStore = nil
			restartedExecutor := &journalCrashExecutor{AgentPlugin: restarted}
			reopened := scheduler.New(dir, restartedExecutor, restarted.SchedulerUpdated)
			restarted.SetScheduler(reopened)
			if err := reopened.Start(); err != nil {
				t.Fatal(err)
			}
			defer reopened.Stop()

			got, err := reopened.Executions(sid, v.ID)
			if err != nil || len(got) != 1 || got[0].ID != first.ID || got[0].RunID != boundary.runID || got[0].State != tc.wantExecutionState || got[0].Prompt != "" {
				t.Fatalf("recovered occurrence: %+v err=%v; want %s/%s", got, err, boundary.runID, tc.wantExecutionState)
			}
			retry, err := reopened.RunNow(sid, v.ID, first.ManualRequestID)
			if err != nil || retry.ID != first.ID || retry.RunID != boundary.runID || retry.State != tc.wantExecutionState {
				t.Fatalf("retry lost recovered identity: %+v err=%v", retry, err)
			}
			if err = reopened.Stop(); err != nil {
				t.Fatal(err)
			}
			if restartedExecutor.recovers.Load() != 1 || restartedExecutor.submits.Load() != 0 || restartedGate.calls.Load() != 0 {
				t.Fatalf("recovery recovers=%d submits=%d model calls=%d",
					restartedExecutor.recovers.Load(), restartedExecutor.submits.Load(), restartedGate.calls.Load())
			}

			after, err := os.ReadFile(journalPath)
			if err != nil {
				t.Fatal(err)
			}
			if tc.crashDuringRun {
				if !bytes.HasPrefix(after, before) || len(after) <= len(before) {
					t.Fatal("nonterminal recovery must append to the original journal")
				}
				assertSchedulerJournalCorrelation(t, journalPath, sid, v.ID, first.ID, boundary.runID, session.StateInterrupted)
			} else if !bytes.Equal(before, after) {
				t.Fatal("terminal recovery unexpectedly modified the journal")
			}
			entries, err := filepath.Glob(filepath.Join(journalDir, "*.jsonl"))
			if err != nil || len(entries) != 1 || entries[0] != journalPath {
				t.Fatalf("recovery created an unexpected journal: %v, err=%v", entries, err)
			}
		})
	}
}

func assertSchedulerJournalCorrelation(t *testing.T, path, sid, scheduleID, executionID, runID, wantState string) {
	t.Helper()
	want := core.InputMetadata{Source: inputSourceScheduled, SourceID: scheduleID, RequestID: executionID}
	var queued int
	var last session.RunStateRecord
	for _, rec := range readRunJournalFile(t, path) {
		if rec.Kind != "state" {
			continue
		}
		if rec.State == "queued" && rec.InputMetadata != nil && *rec.InputMetadata == want {
			queued++
		}
		last = rec
	}
	if queued != 1 || last.SessionID != sid || last.RunID != runID || last.State != wantState {
		t.Fatalf("journal correlation count=%d last=%+v; want %s/%s in %s", queued, last, runID, wantState, sid)
	}
}
