package service

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// 本文件是工具收集：把 hub 命令 / skill / memory / profile / MCP 工具统一
// 组装成 agent 可用的 []core.Tool（collectTools），及 profile 写工具实现。

func (p *AgentPlugin) sandboxConfig() sandbox.Config {
	return *sandbox.NewFromConfig(&p.cfg.Sandbox)
}

func (p *AgentPlugin) collectTools(cfg *sandbox.Config, options runtimeagent.ToolCollectionOptions) []core.Tool {
	return p.collectToolsWithResources(cfg, p.currentResources(), options)
}

func (p *AgentPlugin) collectToolsWithResources(cfg *sandbox.Config, resources *sessionResources, options runtimeagent.ToolCollectionOptions) []core.Tool {
	var tools []core.Tool
	if !options.DisableDefaultTools {
		tools = append(tools, runtimeagent.DefaultTools(cfg, options.HostTools)...)
	}

	if p.hub != nil && p.hub.Tools != nil {
		for _, t := range p.hub.Tools() {
			tool := t
			tools = append(tools, core.Tool{
				Name:        tool.Name,
				Description: tool.Description,
				Parameters:  parseSchema(tool.Schema),
				Metadata:    cloneToolMetadata(tool.Metadata),
				Execute: func(ctx context.Context, args map[string]any) (string, error) {
					if tool.Handler != nil {
						params, err := json.Marshal(args)
						if err != nil {
							return "", fmt.Errorf("tool %s: encode arguments: %w", tool.Name, err)
						}
						result, err := tool.Handler(&model.Context{Ctx: ctx}, params)
						if err != nil {
							return "", fmt.Errorf("tool %s: %w", tool.Name, err)
						}
						if text, ok := result.(string); ok {
							return text, nil
						}
						encoded, err := json.Marshal(result)
						if err != nil {
							return "", fmt.Errorf("tool %s: encode result: %w", tool.Name, err)
						}
						return string(encoded), nil
					}
					if p.hub == nil || p.hub.Eval == nil {
						return "", fmt.Errorf("tool %s: plugin evaluation is unavailable", tool.Name)
					}
					var buf strings.Builder
					err := p.hub.Eval(model.NewContext(ctx, func(s string) { buf.WriteString(s) }, nil, nil), "/"+tool.Name)
					if err != nil {
						return buf.String(), err
					}
					return strings.TrimSpace(buf.String()), nil
				},
			})
		}
	}

	// skill 注册成工具：LLM 自己判断何时加载，调用即把指令正文取回上下文。
	// 内容不常驻 system prompt，按需进上下文，省 token。
	if resources != nil {
		for _, s := range resources.skills {
			skill := s
			tools = append(tools, core.Tool{
				Name:        "skill_" + skill.Name,
				Description: fmt.Sprintf("Load the %s skill. Call it when you need to: %s", skill.Name, skill.Description),
				Parameters:  runtimeagent.NormalizeSchema(nil),
				Execute: func(ctx context.Context, args map[string]any) (string, error) {
					return skill.Content, nil
				},
			})
		}
	}

	// memory_search：agent 主动回顾历史的结构化入口。不依赖 agent 猜档案路径 ——
	// 检索含 closed 的历史档案 + LTM 事实（SearchAll 全量，区别于注入只取 open，
	// agent 主动查档时过期快照不构成误导）。
	if p.deps.MemoryReader != nil {
		tools = append(tools, newMemorySearchTool(p.deps.MemoryReader, options.MemoryAccess))
	} else if p.memory != nil {
		tools = append(tools, core.Tool{
			Name:        "memory_search",
			Description: "Search historical memory: task archive (including completed tasks) and long-term facts. Use when the user asks about past sessions, previous work, or things you did before. Returns ranked task summaries and facts.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query": map[string]any{"type": "string", "description": "search keywords"},
					"top_k": map[string]any{"type": "number", "description": "max results to return"},
				},
				"required": []string{"query"},
			},
			Execute: func(ctx context.Context, args map[string]any) (string, error) {
				query, _ := args["query"].(string)
				if strings.TrimSpace(query) == "" {
					return "", fmt.Errorf("memory_search: empty query")
				}
				topK := 5
				if n, ok := args["top_k"].(float64); ok && int(n) > 0 {
					topK = int(n)
				}
				if topK > 20 {
					topK = 20 // 防模型传超大 top_k 把全部档案渲染进上下文撑爆窗口
				}
				results, err := p.memory.SearchAll(ctx, query, topK, topK)
				if err != nil {
					return "", fmt.Errorf("memory_search: %w", err)
				}
				if len(results) == 0 {
					return "(no matching memory)", nil
				}
				var b strings.Builder
				for _, r := range results {
					switch {
					case r.Task != nil:
						t := r.Task
						fmt.Fprintf(&b, "- task [%s] %s\n", t.Status, runtimeagent.OneLine(t.Title))
						if t.Summary != "" {
							b.WriteString("  " + runtimeagent.OneLine(t.Summary) + "\n")
						}
					case r.Fact != nil:
						f := r.Fact
						if f.Topic != "" {
							fmt.Fprintf(&b, "- fact [%s] %s\n", f.Topic, runtimeagent.OneLine(f.Content))
						} else {
							fmt.Fprintf(&b, "- fact %s\n", runtimeagent.OneLine(f.Content))
						}
					}
				}
				return b.String(), nil
			},
		})
	}

	// profile：agent 写入用户画像 USER.md 的结构化入口。声明式指令层在，
	// 才给 agent 写自己档案的能力 —— 写入即持久化，语义与 memory_search 的只读相对。
	if resources != nil && resources.instruction != nil {
		tools = append(tools, p.profileToolFor(resources.instruction))
	}

	// MCP tool closures retain the snapshot's clients; a refresh never invalidates a
	// runtime's collected tool definitions.
	if resources != nil {
		tools = append(tools, resources.mcpTools...)
	}
	return tools
}

func newMemorySearchTool(reader memory.RunReaderCapability, access runtimeagent.RunMemoryAccess) core.Tool {
	return core.Tool{
		Name:        "memory_search",
		Description: "Search historical memory: task archive (including completed tasks) and long-term facts. Use when the user asks about past sessions, previous work, or things you did before. Returns ranked task summaries and facts.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{"type": "string", "description": "search keywords"},
				"top_k": map[string]any{"type": "number", "description": "max results to return"},
			},
			"required": []string{"query"},
		},
		Execute: func(ctx context.Context, args map[string]any) (string, error) {
			query, _ := args["query"].(string)
			if strings.TrimSpace(query) == "" {
				return "", fmt.Errorf("memory_search: empty query")
			}
			topK := 5
			if n, ok := args["top_k"].(float64); ok && int(n) > 0 {
				topK = int(n)
			}
			if topK > 20 {
				topK = 20
			}
			results, err := runtimeagent.SearchRunMemory(ctx, reader, access, query, topK, topK, true)
			if err != nil {
				return "", fmt.Errorf("memory_search: %w", err)
			}
			if len(results) == 0 {
				return "(no matching memory)", nil
			}
			var b strings.Builder
			for _, result := range results {
				switch {
				case result.Task != nil:
					task := result.Task
					fmt.Fprintf(&b, "- task [%s] %s\n", task.Status, runtimeagent.OneLine(task.Title))
					if task.Summary != "" {
						b.WriteString("  " + runtimeagent.OneLine(task.Summary) + "\n")
					}
				case result.Fact != nil:
					fact := result.Fact
					if fact.Topic != "" {
						fmt.Fprintf(&b, "- fact [%s] %s\n", runtimeagent.OneLine(fact.Topic), runtimeagent.OneLine(fact.Content))
					} else {
						fmt.Fprintf(&b, "- fact %s\n", runtimeagent.OneLine(fact.Content))
					}
				}
			}
			return b.String(), nil
		},
	}
}

func cloneToolMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	return maps.Clone(metadata)
}

// profileTool 返回 agent 更新用户画像的工具。画像条目必须短、信息密度高；
// replace/remove 用唯一子串定位（Hermes 式），写多命中直接报错防误伤。
// 写入语义：落盘持久化，但注入快照冻结 —— 本次会话不生效，/new 或重启后可见。
func (p *AgentPlugin) profileTool() core.Tool {
	return p.profileToolFor(p.deps.Instruction)
}

func (p *AgentPlugin) profileToolFor(instruction *memory.InstructionSet) core.Tool {
	return core.Tool{
		Name: "profile",
		Description: "Update the user profile (USER.md): durable facts about the user's " +
			"preferences, communication style, identity, and corrections. Entries are compact, " +
			"one line each. action=add appends a new entry; action=replace swaps the entry " +
			"uniquely matching old_text; action=remove deletes it. Returns the result and current " +
			"capacity. Changes are saved to disk and take effect next session (/new or restart).",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action":   map[string]any{"type": "string", "description": "add | replace | remove"},
				"content":  map[string]any{"type": "string", "description": "new entry text (for add/replace)"},
				"old_text": map[string]any{"type": "string", "description": "unique substring matching the entry to replace/remove"},
			},
			"required": []string{"action"},
		},
		Execute: func(ctx context.Context, args map[string]any) (string, error) {
			return p.execProfileToolWithInstruction(args, instruction)
		},
	}
}

func (p *AgentPlugin) execProfileTool(args map[string]any) (string, error) {
	return p.execProfileToolWithInstruction(args, p.deps.Instruction)
}

func (p *AgentPlugin) execProfileToolWithInstruction(args map[string]any, instruction *memory.InstructionSet) (string, error) {
	action, _ := args["action"].(string)
	content, _ := args["content"].(string)
	oldText, _ := args["old_text"].(string)
	if instruction == nil || instruction.Profile() == nil {
		return "", fmt.Errorf("profile: instructions not loaded")
	}
	switch action {
	case "add":
		if strings.TrimSpace(content) == "" {
			return "", fmt.Errorf("profile: content required for add")
		}
	case "replace":
		if strings.TrimSpace(content) == "" {
			return "", fmt.Errorf("profile: content required for replace")
		}
		fallthrough
	case "remove":
		if strings.TrimSpace(oldText) == "" {
			return "", fmt.Errorf("profile: old_text required for %s", action)
		}
	default:
		return "", fmt.Errorf("profile: unknown action %q (add|replace|remove)", action)
	}

	res, err := p.applyProfileActionWithInstruction(instruction, action, content, oldText)
	if err != nil {
		return "", err
	}
	used, max := instruction.Profile().Capacity()
	return fmt.Sprintf("%s (USER.md %d/%d chars). Saved to disk; takes effect next session (/new or restart).", res, used, max), nil
}

// applyProfileAction 把一次画像写操作落到 Profile。add/replace/remove 的参数约定：
// add/replace 用 content，replace/remove 用 oldText 定位。
func (p *AgentPlugin) applyProfileAction(action, content, oldText string) (string, error) {
	return p.applyProfileActionWithInstruction(p.deps.Instruction, action, content, oldText)
}

func (p *AgentPlugin) applyProfileActionWithInstruction(instruction *memory.InstructionSet, action, content, oldText string) (string, error) {
	prof := instruction.Profile()
	switch action {
	case "add":
		return prof.AddEntry(content)
	case "replace":
		return prof.ReplaceEntry(oldText, content)
	case "remove":
		return prof.RemoveEntry(oldText)
	default:
		return "", fmt.Errorf("profile: unknown action %q", action)
	}
}

// ---- Util ----

func parseSchema(schema []byte) map[string]any {
	if len(schema) == 0 {
		return map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		}
	}
	var m map[string]any
	json.Unmarshal(schema, &m) // best effort
	return m
}
