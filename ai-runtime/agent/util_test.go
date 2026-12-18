package agent

import (
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

// SDK 展示层 helper 的单元测试：消息描述、文本截断。

func TestDescribeMessage_ToolCallExpandsName(t *testing.T) {
	m := core.Message{
		Role: "assistant",
		ToolCalls: []core.ToolCall{{
			Function: core.ToolCallFunction{Name: "bash", Arguments: `{"command":"ls -la"}`},
		}},
	}
	got := DescribeMessage(m)
	if !strings.Contains(got, "bash(") || !strings.Contains(got, "ls -la") {
		t.Errorf("DescribeMessage = %q, want tool call name+args", got)
	}
	if strings.Contains(got, "\n") {
		t.Errorf("DescribeMessage should be single line, got %q", got)
	}
}

func TestDescribeMessage_FoldsMultiline(t *testing.T) {
	m := core.Message{Role: "tool", Content: "line1\nline2\nline3"}
	got := DescribeMessage(m)
	if strings.Contains(got, "\n") {
		t.Errorf("multiline not folded: %q", got)
	}
	if !strings.Contains(got, "⏎") {
		t.Errorf("fold marker missing: %q", got)
	}
}

func TestTruncate(t *testing.T) {
	if got := Truncate("short", 10); got != "short" {
		t.Errorf("Truncate(short) = %q", got)
	}
	long := "中文内容特别长，用来验证不会切半字符"
	got := Truncate(long, 6)
	if len([]rune(got)) != 7 { // 6 rune + …
		t.Errorf("Truncate got %d runes, want 7: %q", len([]rune(got)), got)
	}
	if got := Truncate("x", 0); got != "x" {
		t.Errorf("Truncate n=0 should not Truncate: %q", got)
	}
}
