package agentcontrol

import (
	"context"
	"errors"
	"fmt"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
)

// ErrEventStreamUnavailable indicates an intentionally unjournaled runtime.
// Frontends may use legacy callbacks only for this case.
var ErrEventStreamUnavailable = errors.New("event stream not enabled")

// ACP commits event subscriptions and their lifecycle references together.

// EventSubscription exposes the read-only event stream and its cancellation handle.
// Consumers observe closure when the context, subscriber, or hub terminates.
type EventSubscription interface {
	Events() <-chan session.SessionEvent
	Close() error
}

// RunSnapshot 是活动 Run 的扁平快照(AttachResult.CurrentRun 的形状):
// 取 AgentRun 按 wire 需要的最小面(RunID/State 字符串),不透传 runtime 句柄
// ——与 PendingApprovalInfo 的「扁平化不泄漏 agent 包结构」纪律同型(方向相反:
// 那处是 agent 结构不进 model,这处是 runtime 观测面收敛为订阅契约的一部分)。
type RunSnapshot struct {
	RunID string
	State string
}

// AttachResult captures the event cursor, replay integrity, active run, and subscription
// observed for one routed session. A nil CurrentRun means no active run.
type AttachResult struct {
	// StartSeq is the requested replay boundary, or the cursor captured before a live-only subscription.
	StartSeq        uint64
	LatestSeq       uint64
	ReplayIntegrity string
	CurrentRun      *RunSnapshot
	Subscription    EventSubscription
	// Runtime identifies the exact instance that owns Subscription. It is used only
	// to validate lifecycle retention and is not part of the wire response.
	Runtime *runtimeagent.SessionRuntime
}

// hubSubscription adapts the SDK hub channel and cancellation function to
// EventSubscription.
type hubSubscription struct {
	ch     <-chan session.SessionEvent
	cancel context.CancelFunc
}

// 编译期断言:hub 通道适配满足订阅契约(签名漂移在编译期暴露,EventJournal
// 断言先例 event_hub.go:76)。
var _ EventSubscription = (*hubSubscription)(nil)

// Events 返回订阅的只读投递通道(hub.Subscribe 的返回原样转交)。
func (s *hubSubscription) Events() <-chan session.SessionEvent { return s.ch }

// Close 取消底层 SDK 订阅:hub 泵退出并关闭投递通道,订阅自注册表摘除
// (event_hub.go pumpEvents 的 defer 路径)。幂等(context.CancelFunc 幂等),
// 恒返回 nil(cancel 无错误面;hub 侧断开经通道关闭可观测,不经本方法返回)。
func (s *hubSubscription) Close() error {
	s.cancel()
	return nil
}

// SubscribeEvents creates a session event subscription independent of the request context.
// It routes the session, initializes the hub, subscribes after afterSeq, and snapshots state.
func (s *Service) SubscribeEvents(sessionID string, afterSeq uint64) (AttachResult, error) {
	return s.subscribeEvents(sessionID, afterSeq, false)
}

// SubscribeLiveEvents starts at an explicitly captured current cursor. Ordinary
// replay then bridges the gap between cursor capture and subscription, so any
// event published after that cursor is still delivered.
func (s *Service) SubscribeLiveEvents(sessionID string) (AttachResult, error) {
	return s.subscribeEvents(sessionID, 0, true)
}

func (s *Service) subscribeEvents(sessionID string, afterSeq uint64, liveOnly bool) (AttachResult, error) {
	rt := s.route(sessionID)
	if rt == nil {
		return AttachResult{}, sessionNotFoundErr(sessionID)
	}
	hub, err := rt.EnsureHub()
	if err != nil {
		return AttachResult{}, fmt.Errorf("agent: session %q: ensure event hub: %w", sessionID, err)
	}
	if hub == nil {
		return AttachResult{}, fmt.Errorf("agent: %w for session %q (persistence disabled)", ErrEventStreamUnavailable, sessionID)
	}
	if liveOnly {
		afterSeq = hub.LatestSeq()
	}
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := hub.Subscribe(ctx, afterSeq)
	if err != nil {
		cancel()
		return AttachResult{}, err
	}
	res := AttachResult{
		StartSeq:        afterSeq,
		LatestSeq:       hub.LatestSeq(),
		ReplayIntegrity: hub.ReplayIntegrity(),
		Subscription:    &hubSubscription{ch: ch, cancel: cancel},
		Runtime:         rt,
	}
	if run := rt.Active(); run != nil {
		res.CurrentRun = &RunSnapshot{RunID: run.ID, State: string(run.State())}
	}
	return res, nil
}
