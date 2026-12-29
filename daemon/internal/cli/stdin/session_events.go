package stdin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// sessionEventStream is a frontend-owned subscription, not a Run callback.
// The selected session reference is retained by the CLI binding until stop.
type sessionEventStream struct {
	sessionID        string
	cancel           context.CancelFunc
	done             chan struct{}
	advanced         chan struct{}
	cursor           atomic.Uint64
	latest           func() uint64
	integrity        func() string
	rt               atomic.Pointer[runtimeagent.SessionRuntime] // session runtime for queue/active observation
	warnedIncomplete atomic.Bool
	announced        map[string]bool // currently pending requests announced to the user
}

// currentRuntime returns the runtime bound to the live subscription; it is
// refreshed when a slow consumer reconnect replaces the runtime instance.
func (s *sessionEventStream) currentRuntime() *runtimeagent.SessionRuntime {
	if s == nil {
		return nil
	}
	return s.rt.Load()
}

type sessionEventSource interface {
	SubscribeEvents(string, uint64) (agentcontrol.AttachResult, error)
}

func (f *StdinFrontend) ensureSessionEvents() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return f.ensureSessionEventsContext(ctx)
}

func (f *StdinFrontend) ensureSessionEventsContext(requestCtx context.Context) error {
	id := f.binding.Get()
	if f.events != nil && f.events.sessionID == id {
		return nil
	}
	f.stopSessionEvents()
	if id == "" {
		return nil
	}
	value, ok := f.engine.Capability(model.SessionSourceCapability)
	source, supported := value.(sessionEventSource)
	if !ok || !supported {
		return fmt.Errorf("session event subscription unavailable")
	}
	var res agentcontrol.AttachResult
	var history []core.Message
	var err error
	if id == f.liveSessionID {
		replay, ok := value.(interface {
			SubscribeSessionHistory(context.Context, string) ([]core.Message, agentcontrol.AttachResult, error)
		})
		if !ok {
			return fmt.Errorf("session history subscription unavailable")
		}
		history, res, err = replay.SubscribeSessionHistory(requestCtx, id)
	} else {
		res, err = source.SubscribeEvents(id, 0)
	}
	if errors.Is(err, agentcontrol.ErrEventStreamUnavailable) {
		return nil // includes a degraded repository with a memory-only runtime
	}
	if err != nil {
		return fmt.Errorf("subscribe session events: %w", err)
	}
	if res.Subscription == nil || res.Runtime == nil || res.Runtime.Hub() == nil {
		if res.Subscription != nil {
			_ = res.Subscription.Close()
		}
		return fmt.Errorf("session event subscription has no runtime hub")
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &sessionEventStream{
		sessionID: id, cancel: cancel, done: make(chan struct{}),
		advanced: make(chan struct{}, 1), latest: res.Runtime.Hub().LatestSeq,
		integrity: res.Runtime.Hub().ReplayIntegrity,
		announced: make(map[string]bool),
	}
	s.rt.Store(res.Runtime)
	s.cursor.Store(res.StartSeq)
	f.events = s
	if id == f.liveSessionID {
		f.replayHistory(history)
	}
	if id == f.liveSessionID && res.CurrentRun != nil {
		f.Write(fmt.Sprintf("Run %s is %s; observing live output.\n", terminalText(res.CurrentRun.RunID), terminalText(res.CurrentRun.State)))
	}
	// Snapshot integrity matters even if no additional events are delivered.
	f.reportReplayIntegrity(s, res.ReplayIntegrity)
	go f.consumeSessionEvents(ctx, s, source, res.Subscription)
	return nil
}

func (f *StdinFrontend) stopSessionEvents() {
	if s := f.events; s != nil {
		s.cancel()
		<-s.done
		f.events = nil
		f.withTerminal(f.stream.finish)
	}
}

// waitLatest is a local presentation barrier: Run completion and HITL callbacks
// may race ahead of the asynchronously delivered events. Do not move the terminal
// underneath a still-rendering message; never block Agent indefinitely if the
// event stream has a persistence/transport failure.
func (s *sessionEventStream) waitLatest() bool {
	target := s.latest()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(10 * time.Millisecond) // concurrent waiters may consume each other's notification
	defer tick.Stop()
	for s.cursor.Load() < target {
		select {
		case <-s.advanced:
		case <-tick.C:
		case <-s.done:
			return false
		case <-timer.C:
			return s.cursor.Load() >= target
		}
	}
	return true
}

func (f *StdinFrontend) consumeSessionEvents(ctx context.Context, s *sessionEventStream, source sessionEventSource, sub agentcontrol.EventSubscription) {
	defer close(s.done)
	// Manager approvals are registered just after permission.requested is
	// emitted; poll the authoritative pending set independently of the event
	// journal, including after attach, timeout or missing permission events.
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		events := sub.Events()
		f.checkSessionSignals(s, true)
	loop:
		for {
			select {
			case <-ctx.Done():
				_ = sub.Close()
				return
			case <-tick.C:
				f.checkSessionSignals(s, true)
			case ev, ok := <-events:
				if !ok {
					break loop
				}
				if ctx.Err() != nil || f.binding.Get() != s.sessionID {
					_ = sub.Close()
					return
				}
				if ev.SessionID != s.sessionID || ev.Seq == 0 || ev.Seq <= s.cursor.Load() {
					continue
				}
				f.renderSessionEvent(ev)
				s.cursor.Store(ev.Seq)
				select {
				case s.advanced <- struct{}{}:
				default:
				}
			}
		}
		_ = sub.Close()
		if ctx.Err() != nil || f.binding.Get() != s.sessionID {
			return
		}
		// A slow consumer can be disconnected by EventHub. Resume from the
		// last event actually rendered, never from the server watermark.
		f.Write("\n[session event stream disconnected; reconnecting]\n")
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
			if f.binding.Get() != s.sessionID {
				return
			}
			f.checkSessionSignals(s, false)
			res, err := source.SubscribeEvents(s.sessionID, s.cursor.Load())
			if err != nil {
				continue
			}
			if res.Subscription != nil {
				if res.Runtime != nil {
					s.rt.Store(res.Runtime)
				}
				f.reportReplayIntegrity(s, res.ReplayIntegrity)
				sub = res.Subscription
				break
			}
		}
	}
}

// The watermark only describes successfully published events. It cannot prove
// completeness: failed key events never advance it. Surface a definite failure
// once per attachment, including a failed final key with no later events.
func (f *StdinFrontend) reportReplayIntegrity(s *sessionEventStream, integrity string) {
	if integrity == runtimeagent.ReplayIntegrityIncomplete && s.warnedIncomplete.CompareAndSwap(false, true) {
		f.Write("\n[session event history incomplete; some output may be missing. Use /resume <session_id> after the Run finishes to reload persisted messages.]\n")
	}
}

func (f *StdinFrontend) checkSessionSignals(s *sessionEventStream, waitForReplay bool) {
	if f.binding.Get() != s.sessionID {
		return
	}
	if s.integrity != nil && !f.isHITL() {
		f.reportReplayIntegrity(s, s.integrity())
	}
	// Present an approval after replaying its prompt/tool call, not above it.
	// During transport failure the manager remains usable independently.
	if waitForReplay && s.latest != nil && s.cursor.Load() < s.latest() {
		return
	}
	source := f.approvalSource()
	if source == nil {
		return
	}
	pending, err := source.PendingApprovals(s.sessionID)
	if err != nil || f.binding.Get() != s.sessionID {
		return
	}
	// The manager's pending set excludes the synchronous TUI Decide callback,
	// so that existing modal approval is never announced a second time.
	current := make(map[string]bool, len(pending))
	for _, request := range pending {
		if request.SessionID != s.sessionID {
			continue
		}
		current[request.RequestID] = true
		if !s.announced[request.RequestID] {
			f.Write(formatPendingApproval(request))
		}
	}
	s.announced = current
}

// renderSessionEvent is shared for interactive and externally submitted Runs.
// Only the provenance label differs; tokens use the very same renderer.
func (f *StdinFrontend) renderSessionEvent(ev session.SessionEvent) {
	switch ev.Type {
	case session.EventRunStarted:
		var data struct {
			InputMetadata core.InputMetadata `json:"input_metadata"`
			Input         string             `json:"input"`
		}
		if err := json.Unmarshal(ev.Payload, &data); err != nil {
			return
		}
		f.withTerminal(func() {
			f.stream.finish()
			if prompt, queued := f.leaveQueuedOwned(ev.RunID); queued {
				f.writeRaw("\n▶ starting queued prompt: " + terminalText(prompt) + "\n")
			}
			f.renderInput(&data.InputMetadata, data.Input)
		})
	case session.EventTextDelta, session.EventThinkingDelta, session.EventToolCall, session.EventToolResult, session.EventAssistantMessageFinalized:
		var token core.Token
		if err := json.Unmarshal(ev.Payload, &token); err != nil {
			return
		}
		kind := model.KindText
		switch ev.Type {
		case session.EventThinkingDelta:
			kind = model.KindThinking
		case session.EventToolCall:
			kind = model.KindToolCall
		case session.EventToolResult:
			kind = model.KindToolResult
		}
		f.handleToken(kind, token.Content, token.Done || ev.Type == session.EventAssistantMessageFinalized)
	case session.EventRunError:
		var data struct {
			Err string `json:"err"`
		}
		if json.Unmarshal(ev.Payload, &data) == nil && data.Err != "" {
			f.Write("\nerror: " + terminalText(data.Err) + "\n")
		}
	case session.EventRunFinished:
		var data struct {
			State   string `json:"state"`
			Started *bool  `json:"started"`
		}
		_ = json.Unmarshal(ev.Payload, &data)
		// A cancelled/failed follower must not close the active Run's stream.
		if data.Started != nil && !*data.Started {
			f.leaveQueuedOwned(ev.RunID)
			f.settleOwnedEnd(ev.RunID)
			return
		}
		f.withTerminal(func() {
			f.leaveQueuedOwned(ev.RunID)
			f.stream.finish()
			if f.settleOwnedRun(ev.RunID) {
				f.sb.Publish(runtimeconfig.EventPhase, runtimeconfig.PhaseEvent{Kind: runtimeconfig.PhaseEnd})
			}
			if data.State != "" && data.State != "completed" {
				f.writeRaw("\nRun " + terminalText(data.State) + "\n")
			}
		})
	}
}

// Provenance and autonomous input may be model-generated. Do not interpret
// control characters in those labels as terminal commands.
func terminalText(text string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' || !unicode.IsControl(r) {
			return r
		}
		return -1
	}, text)
}
