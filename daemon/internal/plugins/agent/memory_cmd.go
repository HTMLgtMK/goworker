package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// 本文件是记忆与任务档案命令：/memory 与 /task。

// ---- /memory 命令 ----

func authorizeMemoryCommand(ctx *model.Context) error {
	if ctx == nil {
		return fmt.Errorf("memory: command context is required: %w", memory.ErrUnauthorized)
	}
	if agentcontrol.HasACPMemoryTransportGrant(ctx.Ctx) &&
		!agentcontrol.ACPMemoryTransportGrantFromCtx(ctx.Ctx).AllowsManagement() {
		return fmt.Errorf("memory: ACP transport is not authorized for management: %w", memory.ErrUnauthorized)
	}
	return nil
}

func (p *AgentPlugin) handleMemory(ctx *model.Context) error {
	if p.memoryService == nil && p.memory == nil {
		ctx.Writer("memory 未启用（检查 config.yaml 的 memory.enabled 与存储目录权限）\n")
		return nil
	}
	args := ctx.Args
	if len(args) == 0 {
		p.memoryHelp(ctx)
		return nil
	}
	if p.memoryService != nil && args[0] != "profile" {
		return p.handleServiceMemory(ctx, args)
	}

	switch args[0] {
	case "help":
		p.memoryHelp(ctx)

	case "add":
		if len(args) < 2 {
			ctx.Writer("用法: /memory add <要记住的事实>\n")
			return nil
		}
		content := strings.TrimSpace(strings.Join(args[1:], " "))
		f := &memory.Fact{Content: content, Topic: "manual", Source: "user"}
		if err := p.memory.AddFact(f); err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ added %s\n", f.ID))

	case "search":
		if len(args) < 2 {
			ctx.Writer("用法: /memory search <关键词> [条数]\n")
			return nil
		}
		n := 8
		q := strings.Join(args[1:], " ")
		if len(args) >= 3 {
			if v, err := strconv.Atoi(args[len(args)-1]); err == nil && v > 0 {
				n = v
				q = strings.Join(args[1:len(args)-1], " ")
			}
		}
		facts, err := p.memory.SearchFacts(q, n)
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		if len(facts) == 0 {
			ctx.Writer("(no matching facts)\n")
			return nil
		}
		ctx.Writer(fmt.Sprintf("facts: %d matched\n\n", len(facts)))
		for i, f := range facts {
			ctx.Writer(fmt.Sprintf("  #%d [%s|%s] %s (%s)\n",
				i+1, f.ID, f.Topic, runtimeagent.Truncate(runtimeagent.OneLine(f.Content), 160), f.UpdatedAt.Format("01-02 15:04")))
		}

	case "list":
		n := 20
		if len(args) >= 2 {
			if v, err := strconv.Atoi(args[1]); err == nil && v > 0 {
				n = v
			}
		}
		facts, err := p.memory.ListFacts(n)
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		if len(facts) == 0 {
			ctx.Writer("(no facts yet — run /agent to auto-extract, or /memory add <text>)\n")
			return nil
		}
		ctx.Writer(fmt.Sprintf("facts: %d\n\n", len(facts)))
		for i, f := range facts {
			ctx.Writer(fmt.Sprintf("  #%d [%s|%s] %s (%s)\n",
				i+1, f.ID, f.Topic, runtimeagent.Truncate(runtimeagent.OneLine(f.Content), 160), f.UpdatedAt.Format("01-02 15:04")))
		}

	case "tasks":
		n := 10
		if len(args) >= 2 {
			if v, err := strconv.Atoi(args[1]); err == nil && v > 0 {
				n = v
			}
		}
		tasks, err := p.memory.ListTasks(n)
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		if len(tasks) == 0 {
			ctx.Writer("(no tasks yet — run /agent then /compact or /new to checkpoint)\n")
			return nil
		}
		ctx.Writer(fmt.Sprintf("tasks: %d\n\n", len(tasks)))
		for i, t := range tasks {
			ctx.Writer(fmt.Sprintf("  #%d [%s|%s] %s\n     %s\n",
				i+1, t.ID, t.Status, runtimeagent.Truncate(runtimeagent.OneLine(t.Title), 80), runtimeagent.Truncate(runtimeagent.OneLine(t.Summary), 160)))
			if len(t.NextSteps) > 0 {
				ctx.Writer("     下一步: " + strings.Join(t.NextSteps, "；") + "\n")
			}
		}

	case "forget":
		if len(args) < 2 {
			ctx.Writer("用法: /memory forget <id> [id...]\n")
			return nil
		}
		for _, id := range args[1:] {
			if err := p.memory.DeleteFact(id); err != nil {
				ctx.Writer(fmt.Sprintf("✘ %v\n", err))
				return nil
			}
		}
		ctx.Writer(fmt.Sprintf("✔ forgot %d\n", len(args)-1))

	case "profile":
		resources := p.currentResources()
		if ctx != nil && ctx.Ctx != nil {
			if rt, err := p.sessionRuntimeIn(ctx.Ctx); err == nil && rt != nil {
				resources = p.resourcesForSession(rt.ID)
			}
		}
		if resources == nil || resources.instruction == nil || resources.instruction.Profile() == nil {
			ctx.Writer("declarative instructions disabled (memory.enabled=false or load failed)\n")
			return nil
		}
		prof := resources.instruction.Profile()
		used, max := prof.Capacity()
		ctx.Writer(fmt.Sprintf("USER.md capacity: %d/%d chars\n", used, max))
		if strings.TrimSpace(prof.Content()) == "" {
			ctx.Writer("(empty — have the agent write via the profile tool, or edit ~/.config/goworker/USER.md by hand)\n")
			return nil
		}
		ctx.Writer(prof.Content() + "\n")

	default:
		ctx.Writer(fmt.Sprintf("未知子命令: %s（使用 /memory help 查看用法）\n", args[0]))
	}
	return nil
}

func (p *AgentPlugin) handleServiceMemory(ctx *model.Context, args []string) error {
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "memory-command"}
	commandContext := ctx.Ctx
	if commandContext == nil {
		commandContext = context.Background()
	}
	switch args[0] {
	case "help":
		p.memoryHelp(ctx)
	case "add":
		if len(args) < 2 {
			ctx.Writer("用法: /memory add <要记住的事实>\n")
			return nil
		}
		content := strings.TrimSpace(strings.Join(args[1:], " "))
		key := fmt.Sprintf("manual:%x", sha256.Sum256([]byte(content)))
		item, err := p.memoryService.Remember(commandContext, actor, memory.ManualInput{
			Key: key, Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal},
			Content: content, Tags: []string{"manual"},
		})
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ added %s\n", item.ID))
	case "search", "list":
		limit, query := 20, ""
		if args[0] == "search" {
			if len(args) < 2 {
				ctx.Writer("用法: /memory search <关键词> [条数]\n")
				return nil
			}
			limit, query = 8, strings.Join(args[1:], " ")
			if len(args) >= 3 {
				if parsed, err := strconv.Atoi(args[len(args)-1]); err == nil && parsed > 0 {
					limit = parsed
					query = strings.Join(args[1:len(args)-1], " ")
				}
			}
		}
		search := memory.SearchQuery{Text: query, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: serviceFactCategories, Limit: limit}
		var items []memory.Item
		var err error
		if args[0] == "search" {
			items, err = p.memoryService.Search(commandContext, actor, search)
		} else {
			items, err = p.memoryService.List(commandContext, actor, search)
		}
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		if len(items) == 0 {
			ctx.Writer("(no matching facts)\n")
			return nil
		}
		ctx.Writer(fmt.Sprintf("facts: %d\n\n", len(items)))
		for i, item := range items {
			ctx.Writer(fmt.Sprintf("  #%d [%s|%s] %s (%s)\n", i+1, item.ID, item.Key,
				runtimeagent.Truncate(runtimeagent.OneLine(item.Content), 160), item.UpdatedAt.Format("01-02 15:04")))
		}
	case "tasks":
		limit := 10
		if len(args) >= 2 {
			if parsed, err := strconv.Atoi(args[1]); err == nil && parsed > 0 {
				limit = parsed
			}
		}
		items, err := p.memoryService.List(commandContext, actor, memory.SearchQuery{
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryTask},
			Limit: limit, IncludeHistory: true,
		})
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		p.writeServiceTasks(ctx, items)
	case "forget":
		if len(args) < 2 {
			ctx.Writer("用法: /memory forget <id> [id...]\n")
			return nil
		}
		for _, id := range args[1:] {
			item, err := p.memoryService.Get(commandContext, actor, memory.ItemID(id))
			if err == nil && item.Category == memory.CategoryTask {
				err = fmt.Errorf("task items must be closed, not forgotten")
			}
			if err == nil {
				err = p.memoryService.Forget(commandContext, actor, item.ID, item.Revision)
			}
			if err != nil {
				ctx.Writer(fmt.Sprintf("✘ %v\n", err))
				return nil
			}
		}
		ctx.Writer(fmt.Sprintf("✔ forgot %d\n", len(args)-1))
	default:
		ctx.Writer(fmt.Sprintf("未知子命令: %s（使用 /memory help 查看用法）\n", args[0]))
	}
	return nil
}

var serviceFactCategories = []memory.Category{
	memory.CategoryProfile, memory.CategoryPreference, memory.CategoryKnowledge,
	memory.CategoryExperience, memory.CategoryLegacy,
}

func (p *AgentPlugin) writeServiceTasks(ctx *model.Context, items []memory.Item) {
	if len(items) == 0 {
		ctx.Writer("(no tasks yet — run /agent then /compact or /new to checkpoint)\n")
		return
	}
	ctx.Writer(fmt.Sprintf("tasks: %d\n\n", len(items)))
	for i, item := range items {
		var value struct {
			Summary   string   `json:"summary"`
			NextSteps []string `json:"next_steps"`
		}
		_ = json.Unmarshal(item.Value, &value)
		ctx.Writer(fmt.Sprintf("  #%d [%s|%s] %s\n     %s\n", i+1, item.ID, item.Status,
			runtimeagent.Truncate(runtimeagent.OneLine(item.Content), 80), runtimeagent.Truncate(runtimeagent.OneLine(value.Summary), 160)))
		if len(value.NextSteps) > 0 {
			ctx.Writer("     下一步: " + strings.Join(value.NextSteps, "；") + "\n")
		}
	}
}

func (p *AgentPlugin) memoryHelp(ctx *model.Context) {
	ctx.Writer("Usage:\n")
	ctx.Writer("  /memory                 — show this help\n")
	ctx.Writer("  /memory add <text>      — manually remember a fact\n")
	ctx.Writer("  /memory search <keyword> [n] — search related facts\n")
	ctx.Writer("  /memory list [n]        — list recent facts (default 20)\n")
	ctx.Writer("  /memory tasks [n]       — list task archive (incl. closed)\n")
	ctx.Writer("  /memory forget <id>...  — delete facts\n")
	ctx.Writer("  /memory profile         — show user profile USER.md (capacity/content)\n")
	ctx.Writer("  /task list|start|end    — manage open tasks\n")
	ctx.Writer("  /rules                  — show effective declarative instructions (AGENTS.md + USER.md)\n")
	ctx.Writer("  /new                    — end session: consolidate + clear STM + reload instructions + inject reminders\n")
}

// ---- /task 命令 ----

func (p *AgentPlugin) handleTask(ctx *model.Context) error {
	return p.withSession(ctx.Ctx, func(runCtx context.Context) error {
		runContext := withPluginContext(ctx, runCtx)
		return p.handleTaskLocked(runContext)
	})
}

func (p *AgentPlugin) handleTaskLocked(ctx *model.Context) error {
	if p.memoryService == nil && p.memory == nil {
		ctx.Writer("memory 未启用（检查 config.yaml 的 memory.enabled 与存储目录权限）\n")
		return nil
	}
	args := ctx.Args
	if len(args) == 0 {
		p.taskHelp(ctx)
		return nil
	}
	if p.memoryService != nil {
		return p.handleServiceTask(ctx, args)
	}

	switch args[0] {
	case "help":
		p.taskHelp(ctx)

	case "list":
		tasks, err := p.memory.OpenTasks(20)
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		if len(tasks) == 0 {
			ctx.Writer("(no open tasks — run /agent then checkpoint via /compact or /new)\n")
			return nil
		}
		ctx.Writer(fmt.Sprintf("tasks: %d open\n\n", len(tasks)))
		for i, t := range tasks {
			ctx.Writer(fmt.Sprintf("  #%d [%s] %s\n     %s\n",
				i+1, t.ID, runtimeagent.Truncate(runtimeagent.OneLine(t.Title), 80), runtimeagent.Truncate(runtimeagent.OneLine(t.Summary), 160)))
			if len(t.NextSteps) > 0 {
				ctx.Writer("     下一步: " + strings.Join(t.NextSteps, "；") + "\n")
			}
		}

	case "start":
		if len(args) < 2 {
			ctx.Writer("用法: /task start <任务标题>\n")
			return nil
		}
		title := strings.TrimSpace(strings.Join(args[1:], " "))
		t := &memory.Task{Title: title, Status: "open"}
		if err := p.memory.UpsertTask(t); err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ 已创建 task %s，后续对话将在检查点时归入\n", t.ID))

	case "end":
		id := ""
		if len(args) >= 2 {
			id = args[1]
		} else if tasks, err := p.memory.OpenTasks(1); err == nil && len(tasks) > 0 {
			id = tasks[0].ID // 默认关最近活跃的 open task
		}
		if id == "" {
			ctx.Writer("(no open task to close)\n")
			return nil
		}
		if err := p.memory.CloseTask(id); err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ 已关闭 task %s\n", id))

	case "checkpoint":
		// PR2:binding 形态解析(命令回合注入的 runtime,与互斥同源;直接调用的
		// 无绑定路径回落 current)。
		s := p.boundSessionIn(ctx.Ctx)
		if s == nil {
			ctx.Writer("✘ Consolidation failed: no active session\n")
			return nil
		}
		sum, err := s.Consolidate(ctx.Ctx)
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ Consolidation failed: %v\n", err))
			return nil
		}
		if notice := runtimeagent.RenderCheckpointNotice(sum); notice != "" {
			ctx.Writer(notice)
		} else {
			ctx.Writer("✔ Session consolidated (no new memory)\n")
		}

	default:
		ctx.Writer(fmt.Sprintf("未知子命令: %s（使用 /task help 查看用法）\n", args[0]))
	}
	return nil
}

func (p *AgentPlugin) handleServiceTask(ctx *model.Context, args []string) error {
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "memory-command"}
	commandContext := ctx.Ctx
	if commandContext == nil {
		commandContext = context.Background()
	}
	switch args[0] {
	case "help":
		p.taskHelp(ctx)
	case "list":
		items, err := p.memoryService.List(commandContext, actor, memory.SearchQuery{
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryTask}, Limit: 20,
		})
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		p.writeServiceTasks(ctx, items)
	case "start":
		if len(args) < 2 {
			ctx.Writer("用法: /task start <任务标题>\n")
			return nil
		}
		item, err := p.memoryService.Remember(commandContext, actor, memory.ManualInput{
			Category: memory.CategoryTask, Scope: memory.Scope{Kind: memory.ScopeGlobal},
			Content: strings.TrimSpace(strings.Join(args[1:], " ")),
		})
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ 已创建 task %s，后续对话将在检查点时归入\n", item.ID))
	case "end":
		var item memory.Item
		var err error
		if len(args) >= 2 {
			item, err = p.memoryService.Get(commandContext, actor, memory.ItemID(args[1]))
		} else {
			items, listErr := p.memoryService.List(commandContext, actor, memory.SearchQuery{
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryTask}, Limit: 1,
			})
			if listErr != nil {
				err = listErr
			} else if len(items) > 0 {
				item = items[0]
			}
		}
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		if item.ID == "" {
			ctx.Writer("(no open task to close)\n")
			return nil
		}
		if item.Category != memory.CategoryTask {
			ctx.Writer("✘ item is not a task\n")
			return nil
		}
		if _, err := p.memoryService.Archive(commandContext, actor, item.ID, item.Revision); err != nil {
			ctx.Writer(fmt.Sprintf("✘ %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ 已关闭 task %s\n", item.ID))
	case "checkpoint":
		runtime, err := p.sessionRuntimeIn(ctx.Ctx)
		if err != nil || runtime == nil {
			ctx.Writer("✘ service-backed checkpoint requires an active session\n")
			return nil
		}
		if _, err := p.requestMemoryCheckpoint(ctx.Ctx, runtime.ID); err != nil {
			ctx.Writer(fmt.Sprintf("✘ service-backed checkpoint unavailable: %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ checkpoint queued for session %s\n", runtime.ID))
	default:
		ctx.Writer(fmt.Sprintf("未知子命令: %s（使用 /task help 查看用法）\n", args[0]))
	}
	return nil
}

func (p *AgentPlugin) taskHelp(ctx *model.Context) {
	ctx.Writer("用法:\n")
	ctx.Writer("  /task               — 显示本帮助\n")
	ctx.Writer("  /task list          — 列出未完成任务\n")
	ctx.Writer("  /task start <标题>   — 手动开始一个新任务（LLM 判定不准时干预）\n")
	ctx.Writer("  /task end [id]      — 关闭任务（默认最近活跃的）\n")
	ctx.Writer("  /task checkpoint    — 立即把当前会话固化进任务档案\n")
}
