package service

import (
	"context"
	"fmt"
	"log/slog"
	"time"
	_ "time/tzdata"
	"unicode/utf8"

	memory "github.com/tinguo/goworker/ai-memory"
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
	cfg := p.configSnapshot()
	if err := p.workspaceReadOnlyReasonWithConfig(cwd, cfg); err != nil {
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
		fallbackReason := ""
		defer func() {
			if fallbackReason != "" {
				// Log only stable reason codes, never provider errors or private
				// input/response bodies. Source is also exposed on the result.
				slog.Debug("greeting generation completed", "source", "fallback", "reason", fallbackReason)
			}
		}()
		if cfg == nil {
			fallbackReason = "configuration_unavailable"
			return fallback
		}
		var reader greeting.MemoryReader
		if p.memory != nil {
			reader = p.memory
		}
		builder := greeting.ContextBuilder{
			ConfigDir: p.paths.ConfigDir, WorkspaceRoot: cfg.Sandbox.AllowedWorkDir, Enabled: cfg.Memory.Enabled,
			Caps:   memory.Cap{UserMaxChars: cfg.Memory.UserMaxChars, AgentsMaxChars: cfg.Memory.AgentsMaxChars},
			Memory: reader, IsDefaultWorkspace: isTmpWorkspacePath,
		}
		material := builder.Build(cwd, req.Locale, time.Now().In(loc))
		slog.Debug("greeting context built", "memory_enabled", cfg.Memory.Enabled,
			"profile_chars", utf8.RuneCountInString(material.Profile),
			"agent_chars", utf8.RuneCountInString(material.AgentInstructions),
			"facts", len(material.Facts), "open_tasks", len(material.OpenTasks))
		if p.providerFactory == nil {
			fallbackReason = "provider_unavailable"
			return fallback
		}
		provider, err := p.providerFactory(cfg)
		if err != nil {
			fallbackReason = "provider_unavailable"
			return fallback
		}
		value, err := greeting.Generate(ctx, provider, cfg.LLM.Current.Model, material)
		if err != nil {
			fallbackReason = greeting.FailureReason(err)
			return fallback
		}
		slog.Debug("greeting generation completed", "source", value.Source)
		value.GeneratedAt = value.GeneratedAt.In(loc)
		return value
	})
	return result.ID, result.Greeting, err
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
