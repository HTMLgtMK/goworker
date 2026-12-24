package service

import (
	"context"
	"errors"
	"log/slog"
	"time"

	aisession "github.com/tinguo/goworker/ai-session"
)

func (p *AgentPlugin) runSessionCleanup(ctx context.Context) {
	defer p.sessionCleanupWG.Done()

	ticker := time.NewTicker(sessionCleanupInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.cleanupEmptySessions(ctx)
		}
	}
}

func (p *AgentPlugin) stopSessionCleanup() {
	p.sessionCleanupMu.Lock()
	p.sessionCleanupStopped = true
	cancel := p.sessionCleanupCancel
	p.sessionCleanupMu.Unlock()

	if cancel != nil {
		cancel()
	}
	p.sessionCleanupWG.Wait()
}

func (p *AgentPlugin) cleanupEmptySessions(ctx context.Context) {
	if p == nil || p.repo == nil || ctx == nil {
		return
	}
	metadata, err := p.repo.List(ctx)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			slog.Warn("agent: session cleanup scan failed", "err", err)
		}
		return
	}
	for _, item := range metadata {
		if err := ctx.Err(); err != nil {
			return
		}
		p.cleanupEmptySession(ctx, item.SessionID)
	}
}

func (p *AgentPlugin) cleanupEmptySession(ctx context.Context, sessionID string) {
	if sessionID == "" || ctx == nil || p.repo == nil {
		return
	}
	// Linearize against connection binding, current-session changes, run completion, and
	// retirement. Repository.DeleteIfEmpty then takes the cross-process session lock and
	// directory flock before its final on-disk check and detach.
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	if s := p.Scheduler(); s != nil && s.ProtectsSession(sessionID) {
		return
	}
	if p.control != nil && len(p.control.SessionBindings(sessionID)) != 0 {
		return
	}
	if current := p.currentSession(); current != nil && current.ID == sessionID {
		return
	}
	if store := p.currentStore(); store != nil && store.SessionID() == sessionID {
		return
	}
	if _, pending := p.pendingSessions[sessionID]; pending {
		return
	}
	if p.isSuspendedRelease(sessionID) {
		return
	}

	if p.manager != nil {
		if rt := p.manager.Get(sessionID); rt != nil {
			if rt.Active() != nil {
				return
			}
			// Retire prevents a run that already captured this pointer from being admitted.
			// tryReleaseSessionLocked also rechecks bindings/current under the same lifecycle lock.
			p.tryReleaseSessionLocked(sessionID)
			if p.manager.Get(sessionID) != nil || p.isSuspendedRelease(sessionID) {
				return
			}
		}
	}
	if p.control != nil && len(p.control.SessionBindings(sessionID)) != 0 {
		return
	}
	if current := p.currentSession(); current != nil && current.ID == sessionID {
		return
	}
	if ctx.Err() != nil {
		return
	}

	deleted, err := p.deleteEmptySessionFromStorage(ctx, sessionID)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			slog.Debug("agent: session cleanup skipped", "session", sessionID, "err", err)
		}
		return
	}
	if deleted {
		slog.Info("agent: removed empty session", "session", sessionID)
	}
}

func (p *AgentPlugin) deleteEmptySessionFromStorage(ctx context.Context, sessionID string) (bool, error) {
	p.aiSessionMu.Lock()
	defer p.aiSessionMu.Unlock()
	if p.aiSessions == nil {
		return p.repo.DeleteIfEmpty(ctx, sessionID)
	}
	id, err := aisession.ParseID(sessionID)
	if err != nil {
		return false, err
	}
	return p.aiSessions.DeleteIfEmpty(ctx, id)
}
