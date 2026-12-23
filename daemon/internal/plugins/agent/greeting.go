package service

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/greeting"
)

type initialGreetingKey struct{}

func greetingScope(connectionID, cwd string, resources *sessionResources) greeting.Scope {
	scope := greeting.Scope{ConnectionID: connectionID, CWD: cwd}
	if resources != nil {
		scope.ResourceID = resources.id
	}
	return scope
}

func (p *AgentPlugin) GenerateDraftGreeting(ctx context.Context, connectionID string, req model.DraftGreetingRequest) (string, session.GreetingState, error) {
	if p.repo == nil || connectionID == "" {
		return "", session.GreetingState{}, fmt.Errorf("greeting: session persistence unavailable")
	}
	if !p.inFlight.enter() {
		return "", session.GreetingState{}, errAgentStopping
	}
	defer p.inFlight.exit()
	cwd, err := normalizeSessionCWD(req.CWD)
	if err != nil {
		return "", session.GreetingState{}, err
	}
	if err := p.workspaceReadOnlyReason(cwd); err != nil {
		return "", session.GreetingState{}, err
	}
	loc := time.UTC
	if req.Timezone != "" {
		loc, err = time.LoadLocation(req.Timezone)
		if err != nil {
			return "", session.GreetingState{}, fmt.Errorf("greeting: invalid timezone")
		}
	}
	resources := p.currentResources()
	scope := greetingScope(connectionID, cwd, resources)
	result, err := p.greetings.Generate(ctx, scope, req.DraftID, func(ctx context.Context) session.GreetingState {
		ctx, cancel := context.WithTimeout(ctx, greeting.GenerationTimeout)
		defer cancel()
		fallback := greeting.Fallback(req.Locale)
		fallback.GeneratedAt = fallback.GeneratedAt.In(loc)
		cfg := p.configSnapshot()
		if cfg == nil || p.providerFactory == nil {
			return fallback
		}
		provider, err := p.providerFactory(cfg)
		if err != nil {
			return fallback
		}
		material := p.greetingContext(resources, cwd, req.Locale, time.Now().In(loc))
		value, err := greeting.Generate(ctx, provider, cfg.LLM.Current.Model, material)
		if err != nil {
			// Provider errors can contain private inputs; do not log their content.
			slog.Debug("greeting generation failed; using fallback")
			return fallback
		}
		value.GeneratedAt = value.GeneratedAt.In(loc)
		return value
	})
	return result.ID, result.Greeting, err
}

// This adapter is deliberately read-only. Project tasks are limited to the
// declared workspace; the global user profile is bounded separately.
func (p *AgentPlugin) greetingContext(resources *sessionResources, cwd, locale string, now time.Time) greeting.Context {
	material := greeting.Context{Locale: locale, LocalTime: now.Format(time.RFC3339)}
	if resources != nil && resources.instruction != nil && resources.instruction.Profile() != nil {
		material.Profile = greetingLimit(resources.instruction.Profile().Content(), 1200)
	}
	if p.memory != nil && cwd != "" {
		// OpenTasks is globally ordered; limit only after workspace filtering,
		// otherwise recent tasks in other projects can hide relevant tasks.
		if tasks, err := p.memory.OpenTasks(0); err == nil {
			for _, task := range tasks {
				if task.Cwd == "" || normalizeSessionCWDSilent(task.Cwd) != cwd {
					continue
				}
				material.OpenTasks = append(material.OpenTasks, greetingLimit(strings.TrimSpace(task.Title+" "+task.Summary), 240))
				if len(material.OpenTasks) == 5 {
					break
				}
			}
		}
	}
	return material
}

func greetingLimit(value string, limit int) string {
	runes := []rune(value)
	if len(runes) > limit {
		return string(runes[:limit])
	}
	return value
}

func (p *AgentPlugin) GetSessionGreeting(sessionID string) (*session.GreetingState, error) {
	if p.repo == nil {
		return nil, fmt.Errorf("greeting: session persistence unavailable")
	}
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	store, release, err := p.titleStoreFor(sessionID)
	if err != nil {
		return nil, err
	}
	defer release()
	return store.Greeting(), nil
}

func (p *AgentPlugin) SessionGreetingAvailable() bool { return p.repo != nil }

var _ model.SessionGreetingSource = (*AgentPlugin)(nil)
