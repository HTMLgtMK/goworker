package service

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/mcp"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// 本文件是 MCP 集成：server 连接（loadMCP）与工具桥接（mcpToolToCore），
// 以及 /mcp 状态查看命令。

// ---- /mcp 命令 ----

func (p *AgentPlugin) handleMCP(ctx *model.Context) error {
	resources := p.currentResources()
	servers := p.cfg.MCP.Servers
	if len(servers) == 0 {
		ctx.Writer("(no MCP servers configured — add mcp.servers to config.yaml)\n")
		return nil
	}
	ctx.Writer(fmt.Sprintf("mcp: %d configured\n\n", len(servers)))
	for _, srv := range servers {
		status := "❌"
		if _, ok := resources.clients[srv.Name]; ok {
			status = "✔"
		}
		ctx.Writer(fmt.Sprintf("  %-14s %s  %s %s\n", srv.Name, status, srv.Command, strings.Join(srv.Args, " ")))
	}
	if n := len(resources.mcpTools); n > 0 {
		ctx.Writer(fmt.Sprintf("\n  tools: %d loaded\n", n))
	}
	return nil
}

// loadMCP preserves the package-level helper used by tests and diagnostics.
func (p *AgentPlugin) loadMCP() {
	resources := &sessionResources{clients: make(map[string]mcp.Client)}
	p.loadMCPInto(resources)
	p.publishResources(resources)
}

func (p *AgentPlugin) loadMCPInto(resources *sessionResources) {
	for _, srv := range p.cfg.MCP.Servers {
		if _, exists := resources.clients[srv.Name]; exists {
			slog.Warn("duplicate mcp server name, skipping", "server", srv.Name)
			continue
		}
		c, err := mcp.NewStdioClient(srv.Command, srv.Args)
		if err != nil {
			slog.Warn("mcp connect failed, skipping", "server", srv.Name, "err", err)
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := c.Initialize(ctx, &mcp.InitializeRequest{
			ProtocolVersion: mcp.LatestProtocolVersion,
			ClientInfo:      mcp.Implementation{Name: "goworker", Version: "0.1.5"},
		}); err != nil {
			cancel()
			_ = c.Close()
			slog.Warn("mcp initialize failed, skipping", "server", srv.Name, "err", err)
			continue
		}
		tools, err := c.ListTools(ctx, &mcp.ListToolsRequest{})
		cancel()
		if err != nil {
			_ = c.Close()
			slog.Warn("mcp tools/list failed, skipping", "server", srv.Name, "err", err)
			continue
		}

		resources.clients[srv.Name] = c
		for _, t := range tools.Tools {
			if tool, ok := p.mcpToolToCore(c, srv.Name, t); ok {
				resources.mcpTools = append(resources.mcpTools, tool)
			}
		}
		slog.Info("mcp connected", "server", srv.Name, "tools", len(tools.Tools))
	}
}

// mcpToolNameRe 限定合成工具名只含 OpenAI 允许的字符（^[a-zA-Z0-9_-]{1,64}$）。
// server/tool 名来自配置或外部 server，可能带空格/点/冒号，必须在源头拦截。
var mcpToolNameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// mcpToolToCore 把 MCP 工具转成 agent 工具。工具名带 server 前缀防跨 server 冲突。
// 名字非法字符或超长时跳过 —— 一个坏工具名会让整个 tools 数组被 OpenAI 400 拒绝。
func (p *AgentPlugin) mcpToolToCore(c mcp.Client, server string, t mcp.Tool) (core.Tool, bool) {
	name := "mcp_" + server + "_" + t.Name
	if !mcpToolNameRe.MatchString(name) {
		slog.Warn("mcp tool name has invalid characters, skipping", "server", server, "tool", t.Name, "name", name)
		return core.Tool{}, false
	}
	if len(name) > 64 {
		slog.Warn("mcp tool name too long, skipping", "server", server, "tool", t.Name, "name", name)
		return core.Tool{}, false
	}
	metadata := map[string]string{
		"risk_level":          "unclassified",
		"requires_permission": "true",
		"allow_always_key":    name,
	}
	// Translate the provider's extension into the one canonical policy field
	// at registration, independently of which approval mode a Run uses.
	if risk, ok := t.Meta["x-goworker/risk_level"].(string); ok {
		if _, err := sandbox.ParseRiskLevel(strings.TrimSpace(risk)); err == nil {
			metadata["risk_level"] = strings.TrimSpace(risk)
		}
	}
	return core.Tool{
		Name:        name,
		Description: t.Description,
		Parameters:  runtimeagent.NormalizeSchema(t.InputSchema),
		Metadata:    metadata,
		Execute: func(ctx context.Context, args map[string]any) (string, error) {
			ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			res, err := c.CallTool(ctx, &mcp.CallToolRequest{Name: t.Name, Arguments: args})
			if err != nil {
				return "", fmt.Errorf("mcp %s: %w", t.Name, err)
			}
			if res.IsError {
				return "", fmt.Errorf("mcp %s: %s", t.Name, mcpContentText(res))
			}
			return mcpContentText(res), nil
		},
	}, true
}

// mcpContentText 把 MCP 返回的 content 块拼成单块文本。
func mcpContentText(res *mcp.CallToolResult) string {
	var b strings.Builder
	for _, blk := range res.Content {
		b.WriteString(blk.Text)
	}
	return b.String()
}
