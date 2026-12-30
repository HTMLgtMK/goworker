package service

import (
	"context"
	"strings"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestLegacyMemoryAndTaskCommandsKeepTheirExplicitSurface(t *testing.T) {
	client, err := memory.NewClient(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("open legacy memory: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close legacy memory: %v", err)
		}
	})
	plugin := &AgentPlugin{memory: client}
	var output strings.Builder
	ctx := &model.Context{Ctx: context.Background(), FrontendContext: model.FrontendContext{
		Writer: func(text string) { output.WriteString(text) },
	}}

	ctx.Args = []string{"add", "prefers", "Go"}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatalf("/memory add: %v", err)
	}
	if !strings.Contains(output.String(), "✔ added ") {
		t.Fatalf("/memory add output = %q", output.String())
	}
	facts, err := client.SearchFacts("Go", 5)
	if err != nil || len(facts) != 1 {
		t.Fatalf("legacy fact after /memory add = %d, %v; want one fact", len(facts), err)
	}

	output.Reset()
	ctx.Args = []string{"search", "Go"}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatalf("/memory search: %v", err)
	}
	if !strings.Contains(output.String(), "facts: 1 matched") || !strings.Contains(output.String(), "prefers Go") {
		t.Fatalf("/memory search output = %q", output.String())
	}

	output.Reset()
	ctx.Args = []string{"list"}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatalf("/memory list: %v", err)
	}
	if !strings.Contains(output.String(), "facts: 1") || !strings.Contains(output.String(), "prefers Go") {
		t.Fatalf("/memory list output = %q", output.String())
	}

	output.Reset()
	ctx.Args = []string{"forget", facts[0].ID}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatalf("/memory forget: %v", err)
	}
	if !strings.Contains(output.String(), "✔ forgot 1") {
		t.Fatalf("/memory forget output = %q", output.String())
	}
	if remaining, err := client.ListFacts(5); err != nil || len(remaining) != 0 {
		t.Fatalf("facts after /memory forget = %d, %v; want none", len(remaining), err)
	}

	output.Reset()
	ctx.Args = []string{"start", "cutover", "verification"}
	if err := plugin.handleTaskLocked(ctx); err != nil {
		t.Fatalf("/task start: %v", err)
	}
	if !strings.Contains(output.String(), "✔ 已创建 task ") {
		t.Fatalf("/task start output = %q", output.String())
	}
	tasks, err := client.OpenTasks(5)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("open tasks after /task start = %d, %v; want one", len(tasks), err)
	}

	output.Reset()
	ctx.Args = []string{"list"}
	if err := plugin.handleTaskLocked(ctx); err != nil {
		t.Fatalf("/task list: %v", err)
	}
	if !strings.Contains(output.String(), "tasks: 1 open") || !strings.Contains(output.String(), "cutover verification") {
		t.Fatalf("/task list output = %q", output.String())
	}

	output.Reset()
	ctx.Args = []string{"end", tasks[0].ID}
	if err := plugin.handleTaskLocked(ctx); err != nil {
		t.Fatalf("/task end: %v", err)
	}
	if !strings.Contains(output.String(), "✔ 已关闭 task ") {
		t.Fatalf("/task end output = %q", output.String())
	}
	if open, err := client.OpenTasks(5); err != nil || len(open) != 0 {
		t.Fatalf("open tasks after /task end = %d, %v; want none", len(open), err)
	}

	output.Reset()
	ctx.Args = []string{"tasks"}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatalf("/memory tasks: %v", err)
	}
	if !strings.Contains(output.String(), "tasks: 1") || !strings.Contains(output.String(), "["+tasks[0].ID+"|closed]") {
		t.Fatalf("/memory tasks did not preserve closed history: %q", output.String())
	}
}
