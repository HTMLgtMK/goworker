package stdin

import (
	"bytes"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
)

func TestReplayHistoricalMessagesAsFinalBlocks(t *testing.T) {
	cfg := config.Default()
	f := NewStdinFrontend(engine.NewEngine(cfg, cfg.ToRuntime(), nil), &cfg.Frontend.Stdin)
	f.termWidth.Store(80)
	var out bytes.Buffer
	f.stream.out, f.stream.errOut = &out, &out
	history := []core.Message{
		{Role: "user", Content: "old user"},
		{Role: "assistant", Thinking: core.Thinking{Text: "old thought"}, ToolCalls: []core.ToolCall{{ID: "1", Function: core.ToolCallFunction{Name: "test_tool", Arguments: "{}"}}}},
		{Role: "tool", ToolCallID: "1", Content: "old tool result"},
		{Role: "assistant", Content: "old answer"},
		{Role: "user", Content: "scheduled input", InputMetadata: &core.InputMetadata{Source: "scheduled", SourceID: "test-cron"}},
		{Role: "assistant", Content: "scheduled answer"},
		{Role: "system", Content: "hidden system prompt"},
	}
	f.replayHistory(history)
	got := stripANSI(out.String())
	for _, want := range []string{"old user", "old thought", "test_tool({})", "old tool result", "old answer", "Cron · test-cron", "scheduled input", "scheduled answer"} {
		if strings.Count(got, want) != 1 {
			t.Fatalf("expected one %q: %s", want, got)
		}
	}
	if strings.Contains(got, "hidden system prompt") || f.stream.started {
		t.Fatal("history exposed system content or left streaming state")
	}
}
