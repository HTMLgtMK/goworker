package session

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
)

// 本文件是磁盘格式回归测试：守护 jsonl 记录序列化为扁平单行、字段名不变的契约。
// 任何改动如果让 Record 序列化偏离旧聚合格式（key 名/嵌套结构/字段丢失），这里立刻红。

func TestRecord_MarshalFlatFormat(t *testing.T) {
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	recs := []Record{
		newMsgRecord("m_01", "s_01", "assistant", "hello",
			[]core.ToolCall{{ID: "t1", Type: "function"}}, "tc1", "", now),
		newCompactRecord("s_01", "", "summary text", "m_01", "m_03", now),
		newHeadRecord("m_08", now),
		newCheckpointRecord("ck_1", "m_08", "preview", now),
		newCursorRecord("m_08", now),
		// Plan A1 新增 kind：workspace（path + created_at）、archived（仅 created_at）
		newWorkspaceRecord("/tmp/wk/demo", now),
		newArchivedRecord(now),
		newSecurityStateRecord(1, ApprovalModeAuto, now),
		newSecurityRuleRecord(2, "grant", ScopedRule{
			ID: "rule-1", ToolID: "goworker_fs_write", Scope: json.RawMessage(`{"path":"workspace/**"}`),
			Risk: "low", Effects: []string{"write"}, Origin: ScopedRuleOriginLegacyImport, SourceRuleID: "legacy-1",
		}, now),
	}
	want := []string{
		`{"kind":"msg","id":"m_01","parent":"s_01","role":"assistant","content":"hello","tool_calls":[{"id":"t1","type":"function","function":{"name":"","arguments":""}}],"tool_call_id":"tc1","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"compact","id":"s_01","summary":"summary text","covered_from":"m_01","covered_to":"m_03","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"head","tail":"m_08","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"checkpoint","id":"ck_1","at":"m_08","preview":"preview","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"cursor","msg_id":"m_08","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"workspace","path":"/tmp/wk/demo","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"archived","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"security_state","version":1,"revision":1,"approval_mode":"auto","created_at":"2024-01-01T00:00:00Z"}`,
		`{"kind":"security_rule","version":1,"revision":2,"action":"grant","rule_id":"rule-1","tool_id":"goworker_fs_write","scope":{"path":"workspace/**"},"risk":"low","effects":["write"],"origin":"legacy_import","source_rule_id":"legacy-1","created_at":"2024-01-01T00:00:00Z"}`,
	}

	for i, r := range recs {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal rec[%d]: %v", i, err)
		}
		if string(b) != want[i] {
			t.Errorf("rec[%d] serialized mismatch:\n got  %s\n want %s", i, string(b), want[i])
		}
	}
}

func TestRecordEvidenceOnlyRoundTripsForOriginalMessages(t *testing.T) {
	provenance := EvidenceProvenance{
		OwnerID: "owner-1", IncarnationID: "inc-1", Source: "trusted", Eligible: true,
	}
	original := newMsgRecord("m_original", "", "user", "hello", nil, "", "", time.Now())
	original.Evidence = &provenance
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal original evidence: %v", err)
	}
	var restored Record
	if err := json.Unmarshal(data, &restored); err != nil {
		t.Fatalf("unmarshal original evidence: %v", err)
	}
	if restored.Evidence == nil || *restored.Evidence != provenance {
		t.Fatalf("original evidence = %+v, want %+v", restored.Evidence, provenance)
	}

	clone := newMsgRecord("m_clone", "m_original", "user", "hello", nil, "", "m_original", time.Now())
	clone.Evidence = &provenance
	data, err = json.Marshal(clone)
	if err != nil {
		t.Fatalf("marshal clone evidence: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatalf("inspect clone record: %v", err)
	}
	if _, ok := fields["evidence"]; ok {
		t.Fatalf("serialized clone contains evidence: %s", data)
	}

	injected, err := json.Marshal(map[string]any{
		"kind": kindMsg, "id": "m_clone", "clone_of": "m_original", "evidence": provenance,
	})
	if err != nil {
		t.Fatalf("marshal injected clone evidence: %v", err)
	}
	if err := json.Unmarshal(injected, &restored); err != nil {
		t.Fatalf("unmarshal injected clone evidence: %v", err)
	}
	if restored.Evidence != nil {
		t.Fatalf("clone evidence = %+v, want nil", restored.Evidence)
	}
}

func TestRecord_UnmarshalOldFormat(t *testing.T) {
	// 旧聚合格式的行（含本类型之外的 key）必须能解析，多余 key 忽略。
	var r Record
	if err := json.Unmarshal([]byte(`{"kind":"msg","id":"m_01","parent":"s_01","role":"user","content":"hi","tail":"ignored","created_at":"2024-01-01T00:00:00Z"}`), &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if r.Kind != kindMsg || r.Msg == nil {
		t.Fatalf("kind=%q Msg=%v, want msg with Msg set", r.Kind, r.Msg)
	}
	if r.NodeID() != "m_01" || r.ParentID() != "s_01" || r.Msg.Role != "user" || r.Msg.Content != "hi" {
		t.Errorf("msg fields wrong: id=%q parent=%q role=%q content=%q",
			r.NodeID(), r.ParentID(), r.Msg.Role, r.Msg.Content)
	}

	var c Record
	if err := json.Unmarshal([]byte(`{"kind":"compact","id":"s_01","summary":"s","covered_from":"a","covered_to":"b","created_at":"2024-01-01T00:00:00Z"}`), &c); err != nil {
		t.Fatalf("unmarshal compact: %v", err)
	}
	if c.Comp == nil || c.Comp.Summary != "s" || c.Comp.CoveredFrom != "a" || c.Comp.CoveredTo != "b" {
		t.Errorf("compact fields wrong: %+v", c.Comp)
	}
}

func TestStoreTitlePreservesLegacyTitle(t *testing.T) {
	dir := t.TempDir()
	legacy := `{"kind":"title","title":"Existing title","source":"manual","state":"manual","created_at":"2024-01-01T00:00:00Z"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "current.jsonl"), []byte(legacy), 0o600); err != nil {
		t.Fatalf("write legacy title: %v", err)
	}

	store, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	if title := store.Title(); title.Title != "Existing title" || !title.CreatedAt.Equal(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("legacy title = %+v, want title and timestamp preserved", title)
	}
	if title := store.Title(); title.Title != "Existing title" || !title.CreatedAt.Equal(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("legacy title = %+v, want title and timestamp preserved", title)
	}
	if _, err := store.AppendTitle("New title"); err != nil {
		t.Fatalf("AppendTitle: %v", err)
	}
	if title := store.Title(); title.Title != "New title" {
		t.Fatalf("title = %+v, want last appended title", title)
	}
	data, err := os.ReadFile(filepath.Join(dir, "current.jsonl"))
	if err != nil {
		t.Fatalf("read title records: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	var latest map[string]json.RawMessage
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &latest); err != nil {
		t.Fatalf("decode latest title record: %v", err)
	}
	if _, ok := latest["source"]; ok {
		t.Fatalf("new title record contains legacy source field: %s", lines[len(lines)-1])
	}
	if _, ok := latest["state"]; ok {
		t.Fatalf("new title record contains legacy state field: %s", lines[len(lines)-1])
	}
}

// TestRecord_WorkspaceArchivedRoundtrip verifies workspace and archived records preserve
// their fields and creation timestamps through JSON round trips.
func TestRecord_WorkspaceArchivedRoundtrip(t *testing.T) {
	now := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	var w Record
	wLine := `{"kind":"workspace","path":"/tmp/wk/x","created_at":"2024-06-01T12:00:00Z"}`
	if err := json.Unmarshal([]byte(wLine), &w); err != nil {
		t.Fatalf("unmarshal workspace: %v", err)
	}
	if w.Kind != kindWorkspace || w.Ws == nil || w.Ws.Path != "/tmp/wk/x" {
		t.Fatalf("workspace record = %+v, want Ws.Path=/tmp/wk/x", w)
	}
	if !w.Created().Equal(now) {
		t.Errorf("workspace Created() = %v, want %v", w.Created(), now)
	}
	// 往返一致（字节级断言已由 TestRecord_MarshalFlatFormat 覆盖，这里验结构等价）
	b, err := json.Marshal(w)
	if err != nil {
		t.Fatalf("marshal workspace: %v", err)
	}
	if string(b) != wLine {
		t.Errorf("workspace roundtrip mismatch:\n got  %s\n want %s", string(b), wLine)
	}

	var a Record
	aLine := `{"kind":"archived","created_at":"2024-06-01T12:00:00Z"}`
	if err := json.Unmarshal([]byte(aLine), &a); err != nil {
		t.Fatalf("unmarshal archived: %v", err)
	}
	if a.Kind != kindArchived || a.Arc == nil {
		t.Fatalf("archived record = %+v, want Arc set", a)
	}
	if !a.Created().Equal(now) {
		t.Errorf("archived Created() = %v, want %v", a.Created(), now)
	}
	b, err = json.Marshal(a)
	if err != nil {
		t.Fatalf("marshal archived: %v", err)
	}
	if string(b) != aLine {
		t.Errorf("archived roundtrip mismatch:\n got  %s\n want %s", string(b), aLine)
	}
}

// TestRecord_UnknownKindTolerated verifies unknown kinds deserialize without errors
// or populating a known field group.
func TestRecord_UnknownKindTolerated(t *testing.T) {
	var r Record
	if err := json.Unmarshal([]byte(`{"kind":"future_kind","x":1,"created_at":"2024-06-01T12:00:00Z"}`), &r); err != nil {
		t.Fatalf("unknown kind must not error: %v", err)
	}
	if r.Kind != "future_kind" {
		t.Errorf("kind = %q, want preserved as-is", r.Kind)
	}
	if r.Msg != nil || r.Comp != nil || r.Head != nil || r.CK != nil || r.Cur != nil || r.Meta != nil || r.Ws != nil || r.Arc != nil {
		t.Errorf("unknown kind must not populate any field group: %+v", r)
	}
}
