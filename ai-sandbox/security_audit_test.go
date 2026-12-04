package sandbox

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSecurityAuditRecord(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "audit")
	logger, err := OpenAudit(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logger.Close() })
	entry := SecurityAuditEntry{
		Timestamp: time.Unix(1, 0).UTC(), SessionID: "session-1", RunID: "run-1",
		ToolCallID: "call-1", ToolName: "bash", ApprovalMode: "auto",
		RiskLevel: "high", Effects: []string{"network"}, Source: "reviewer",
		ReasonCode: "review_denied", Decision: "deny", Outcome: "blocked", DurationMS: 42,
	}
	if err := logger.RecordSecurity(entry); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "audit.jsonl")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("audit file permissions = %o; want 600", info.Mode().Perm())
	}
	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Errorf("audit directory permissions = %o; want 700", dirInfo.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"session_id", "run_id", "tool_call_id", "approval_mode", "reason_code", "duration_ms"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("missing audit field %q", key)
		}
	}
	for _, key := range []string{"command", "arguments", "prompt", "raw_input"} {
		if _, ok := decoded[key]; ok {
			t.Errorf("sensitive field %q present in security audit", key)
		}
	}
}

func TestSecurityAuditReportsWriteFailure(t *testing.T) {
	logger, err := OpenAudit(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}
	if err := logger.RecordSecurity(SecurityAuditEntry{ReasonCode: "test"}); err == nil || !strings.Contains(err.Error(), "audit") {
		t.Fatalf("RecordSecurity after close = %v; want contextual error", err)
	}
}
