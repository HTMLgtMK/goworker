package session

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
)

func TestSecurityStateAppendOnlyAndReopen(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	if got := store.SecurityState(); got.ApprovalMode != ApprovalModeManual {
		t.Fatalf("initial mode = %q, want manual", got.ApprovalMode)
	}
	if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	rule := securityTestRule()
	if err := store.AddScopedRule(rule); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	state := store.SecurityState()
	if state.ApprovalMode != ApprovalModeAuto || len(state.Rules) != 1 || state.Revision != 2 {
		t.Fatalf("state = %+v, want auto mode, one rule, revision 2", state)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openSecurityStore(t, dir)
	defer reopened.Close()
	got := reopened.SecurityState()
	if got.ApprovalMode != ApprovalModeAuto || len(got.Rules) != 1 || got.Rules[0].ID != rule.ID || got.Revision != 2 {
		t.Fatalf("reopened state = %+v, want mode and rule restored", got)
	}
	contents, err := os.ReadFile(reopened.path)
	if err != nil {
		t.Fatalf("read session log: %v", err)
	}
	if strings.Count(string(contents), `"kind":"security_state"`) != 1 ||
		strings.Count(string(contents), `"kind":"security_rule"`) != 1 {
		t.Fatalf("security mutations were not appended independently: %s", contents)
	}
}

func TestSecurityStateInvalidRecordsFailClosed(t *testing.T) {
	tests := []struct {
		name string
		rows string
	}{
		{
			name: "invalid mode",
			rows: `{"kind":"security_state","version":1,"revision":1,"approval_mode":"allow-all"}` + "\n",
		},
		{
			name: "unsupported version",
			rows: `{"kind":"security_state","version":99,"revision":1,"approval_mode":"auto"}` + "\n",
		},
		{
			name: "malformed authorization",
			rows: `{"kind":"security_rule","version":1,"revision":1,"action":"grant","rule_id":"rule-1","tool_id":"tool","scope":[],"risk":"low","created_at":"2026-11-30T12:00:00Z"}` + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			store := openSecurityStore(t, dir)
			path := store.path
			if err := store.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := os.WriteFile(path, []byte(tt.rows), 0o600); err != nil {
				t.Fatalf("write invalid record: %v", err)
			}
			reopened := openSecurityStore(t, dir)
			defer reopened.Close()
			if got := reopened.SecurityState(); got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
				t.Fatalf("invalid records did not fail closed: %+v", got)
			}
			if _, err := reopened.SecurityStateChecked(); !errors.Is(err, ErrSecurityStateInvalid) {
				t.Fatalf("checked state error = %v, want ErrSecurityStateInvalid", err)
			}
		})
	}
}

func TestSecurityStateInvalidLaterRecordClearsPriorAuthorization(t *testing.T) {
	badRecords := []struct {
		name string
		line string
	}{
		{
			name: "future schema",
			line: `{"kind":"security_state","version":2,"revision":3,"approval_mode":"auto","created_at":"2026-11-30T12:00:00Z"}`,
		},
		{
			name: "stale revision",
			line: `{"kind":"security_state","version":1,"revision":1,"approval_mode":"manual","created_at":"2026-11-30T12:00:00Z"}`,
		},
		{
			name: "invalid mode",
			line: `{"kind":"security_state","version":1,"revision":3,"approval_mode":"allow-all","created_at":"2026-11-30T12:00:00Z"}`,
		},
		{
			name: "malformed revoke",
			line: `{"kind":"security_rule","version":1,"revision":3,"action":"revoke","rule_id":"rule-1","tool_id":"unexpected","created_at":"2026-11-30T12:00:00Z"}`,
		},
		{
			name: "unparseable security row",
			line: `{"kind":"security_rule","version":"invalid","revision":3,"action":"revoke","rule_id":"rule-1","created_at":"2026-11-30T12:00:00Z"}`,
		},
		{
			name: "truncated revoke row",
			line: `{"kind":"security_rule"`,
		},
	}
	for _, tt := range badRecords {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			store := openSecurityStore(t, dir)
			if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
				t.Fatalf("SetApprovalMode: %v", err)
			}
			if err := store.AddScopedRule(securityTestRule()); err != nil {
				t.Fatalf("AddScopedRule: %v", err)
			}
			path := store.path
			if err := store.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatalf("open log: %v", err)
			}
			if _, err := f.WriteString(tt.line + "\n"); err != nil {
				_ = f.Close()
				t.Fatalf("append bad security record: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close log: %v", err)
			}
			reopened := openSecurityStore(t, dir)
			defer reopened.Close()
			state := reopened.SecurityState()
			if state.ApprovalMode != ApprovalModeManual || len(state.Rules) != 0 {
				t.Fatalf("bad later record retained prior authorization: %+v", state)
			}
		})
	}
}

func TestSecurityStateMalformedTailFailsClosed(t *testing.T) {
	for _, partial := range []struct {
		name string
		line string
	}{
		{name: "truncated security kind", line: `{"kind":"security_ru`},
		{name: "truncated revoke kind", line: `{"kind":"security_rule"`},
		{name: "missing kind", line: `{"action":"revoke"`},
	} {
		t.Run(partial.name, func(t *testing.T) {
			dir := t.TempDir()
			store := openSecurityStore(t, dir)
			if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
				t.Fatalf("SetApprovalMode: %v", err)
			}
			if err := store.AddScopedRule(securityTestRule()); err != nil {
				t.Fatalf("AddScopedRule: %v", err)
			}
			path := store.path
			if err := store.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := appendFile(path, partial.line); err != nil {
				t.Fatalf("append partial tail: %v", err)
			}

			reopened := openSecurityStore(t, dir)
			defer reopened.Close()
			if got := reopened.SecurityState(); got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
				t.Fatalf("malformed tail retained prior authorization: %+v", got)
			}
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read log: %v", err)
			}
			if !strings.HasSuffix(string(contents), partial.line) {
				t.Fatalf("malformed tail was truncated: %s", contents)
			}
		})
	}
}

func appendFile(path, data string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func TestSecurityStateMalformedTailBlocksAppendsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	if err := store.AddScopedRule(securityTestRule()); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	path := store.path
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := appendFile(path, `{"kind":"security_ru`); err != nil {
		t.Fatalf("append malformed tail: %v", err)
	}

	reopened := openSecurityStore(t, dir)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log before append attempt: %v", err)
	}
	if _, err := reopened.Commit([]core.Message{{MsgID: "must-not-append", Role: "user", Content: "hello"}}); !errors.Is(err, ErrSecurityStateInvalid) {
		t.Fatalf("Commit error = %v, want ErrSecurityStateInvalid", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened store: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log after append attempt: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("failed Commit changed malformed log tail: before=%q after=%q", before, after)
	}

	again := openSecurityStore(t, dir)
	defer again.Close()
	if got := again.SecurityState(); got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("security state after repeated reopen = %+v, want manual with no grants", got)
	}
}

func TestSecurityStateMalformedInteriorRowPreservesConversationReplay(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	messages, err := store.Commit([]core.Message{
		{MsgID: "malformed-row-1", Role: "user", Content: "first"},
		{MsgID: "malformed-row-2", Role: "assistant", Content: "second"},
	})
	if err != nil || len(messages) != 2 {
		t.Fatalf("Commit: messages=%d err=%v", len(messages), err)
	}
	if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	if err := store.AddScopedRule(securityTestRule()); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	path := store.path
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	title, err := json.Marshal(newTitleRecord("after malformed row", time.Now()))
	if err != nil {
		t.Fatalf("marshal title: %v", err)
	}
	if err := appendFile(path, "not-json\n"+string(title)+"\n"); err != nil {
		t.Fatalf("append malformed interior row: %v", err)
	}

	reopened := openSecurityStore(t, dir)
	defer reopened.Close()
	if got := reopened.SecurityState(); got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("malformed interior row did not fail closed: %+v", got)
	}
	if got := reopened.OriginalMessages(); len(got) != 2 || got[0].MsgID != "malformed-row-1" || got[1].MsgID != "malformed-row-2" {
		t.Fatalf("conversation replay changed around malformed row: %+v", got)
	}
}

func TestSecurityStateArchiveIsReadOnly(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	if err := store.MarkArchived(); err != nil {
		t.Fatalf("MarkArchived: %v", err)
	}
	before := store.SecurityState()
	if err := store.SetApprovalMode(ApprovalModeManual); err == nil {
		t.Fatal("SetApprovalMode on archived session succeeded")
	}
	if err := store.AddScopedRule(securityTestRule()); err == nil {
		t.Fatal("AddScopedRule on archived session succeeded")
	}
	if err := store.RevokeScopedRule("missing"); err == nil {
		t.Fatal("RevokeScopedRule on archived session succeeded")
	}
	if got := store.SecurityState(); got.ApprovalMode != before.ApprovalMode || got.Revision != before.Revision {
		t.Fatalf("archived state changed: got %+v, before %+v", got, before)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened := openSecurityStore(t, dir)
	defer reopened.Close()
	if err := reopened.SetApprovalMode(ApprovalModeManual); err == nil {
		t.Fatal("SetApprovalMode on reopened archived session succeeded")
	}
}

func TestSecurityStatePersistenceFailureDoesNotApply(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	store.mu.Lock()
	if err := store.file.Close(); err != nil {
		store.mu.Unlock()
		t.Fatalf("close underlying file: %v", err)
	}
	store.mu.Unlock()
	if err := store.SetApprovalMode(ApprovalModeAuto); err == nil {
		t.Fatal("SetApprovalMode after underlying write handle closed succeeded")
	}
	if got := store.SecurityState().ApprovalMode; got != ApprovalModeManual {
		t.Fatalf("in-memory mode after failed persistence = %q, want manual", got)
	}
	if err := store.Close(); err == nil {
		t.Fatal("Close after underlying file was closed unexpectedly succeeded")
	}
	reopened := openSecurityStore(t, dir)
	defer reopened.Close()
	if got := reopened.SecurityState().ApprovalMode; got != ApprovalModeManual {
		t.Fatalf("persisted mode after failed write = %q, want manual", got)
	}
}

func TestSecurityStateSyncFailureRollsBackUnconfirmedAuthorization(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	store.syncAppend = func() error { return errors.New("injected sync failure") }
	if err := store.AddScopedRule(securityTestRule()); err == nil {
		t.Fatal("AddScopedRule reported success after sync failure")
	}
	store.syncAppend = nil
	beforeClose := store.SecurityState()
	if beforeClose.ApprovalMode != ApprovalModeAuto || len(beforeClose.Rules) != 0 || beforeClose.Revision != 1 {
		t.Fatalf("failed authorization changed in-memory state: %+v", beforeClose)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openSecurityStore(t, dir)
	state := reopened.SecurityState()
	if state.ApprovalMode != ApprovalModeAuto || len(state.Rules) != 0 || state.Revision != 1 {
		t.Fatalf("failed authorization resurrected after reopen: %+v", state)
	}
	if err := reopened.AddScopedRule(securityTestRule()); err != nil {
		t.Fatalf("AddScopedRule after reopen: %v", err)
	}
	if got := reopened.SecurityState(); got.Revision != 2 || len(got.Rules) != 1 {
		t.Fatalf("revision reused or grant missing after recovery: %+v", got)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened store: %v", err)
	}
}

func TestSecurityStateRollbackFailureRemainsPoisonedAfterReopen(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	store.syncAppend = func() error {
		if err := store.file.Close(); err != nil {
			return err
		}
		return errors.New("injected sync failure")
	}
	if err := store.AddScopedRule(securityTestRule()); !errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("AddScopedRule error = %v, want ErrStorePoisoned", err)
	}
	if got := store.SecurityState(); got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("poisoned in-memory state = %+v, want manual with no grants", got)
	}
	if err := store.SetApprovalMode(ApprovalModeAuto); !errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("SetApprovalMode error = %v, want ErrStorePoisoned", err)
	}
	if err := store.Close(); err == nil {
		t.Fatal("Close after injected descriptor failure unexpectedly succeeded")
	}

	reopened := openSecurityStore(t, dir)
	defer reopened.Close()
	if got := reopened.SecurityState(); got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("poisoned persisted state = %+v, want manual with no grants", got)
	}
	if err := reopened.AddScopedRule(securityTestRule()); !errors.Is(err, ErrStorePoisoned) {
		t.Fatalf("AddScopedRule after reopen error = %v, want ErrStorePoisoned", err)
	}
}

func TestSecurityStateIndependentOfRewindAndCompact(t *testing.T) {
	store := openSecurityStore(t, t.TempDir())
	defer store.Close()
	committed, err := store.Commit([]core.Message{
		{MsgID: "security-msg-1", Role: "user", Content: "first"},
		{MsgID: "security-msg-2", Role: "assistant", Content: "second"},
	})
	if err != nil || len(committed) != 2 {
		t.Fatalf("Commit: committed=%d err=%v", len(committed), err)
	}
	if err := store.SetApprovalMode(ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	if err := store.AddScopedRule(securityTestRule()); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	before := store.SecurityState()
	if err := store.SetHead("security-msg-1"); err != nil {
		t.Fatalf("SetHead: %v", err)
	}
	if err := store.Compact("security-msg-1", "security-msg-1", "summary"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	got := store.SecurityState()
	if got.ApprovalMode != before.ApprovalMode || got.Revision != before.Revision || len(got.Rules) != len(before.Rules) {
		t.Fatalf("rewind/compact changed security state: got %+v, before %+v", got, before)
	}
}

func TestScopedRuleRevocationSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	store := openSecurityStore(t, dir)
	if err := store.AddScopedRule(securityTestRule()); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	if err := store.RevokeScopedRule("rule-1"); err != nil {
		t.Fatalf("RevokeScopedRule: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened := openSecurityStore(t, dir)
	defer reopened.Close()
	state := reopened.SecurityState()
	if len(state.Rules) != 0 || state.Revision != 2 {
		t.Fatalf("replayed state = %+v, want revoked rule and revision 2", state)
	}
}

func TestSecurityStateRuleCopiesAndRevocation(t *testing.T) {
	store := openSecurityStore(t, t.TempDir())
	defer store.Close()
	rule := securityTestRule()
	if err := store.AddScopedRule(rule); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	rule.Scope[0] = '['
	rule.Effects[0] = "mutated"
	state := store.SecurityState()
	if !json.Valid(state.Rules[0].Scope) || string(state.Rules[0].Scope) != `{"path":"workspace/**"}` {
		t.Fatalf("stored scope aliased caller data: %s", state.Rules[0].Scope)
	}
	if state.Rules[0].Effects[0] != "write" {
		t.Fatalf("stored effects aliased caller data: %v", state.Rules[0].Effects)
	}
	state.Rules[0].Scope[0] = '['
	state.Rules[0].Effects[0] = "mutated again"
	if got := store.SecurityState().Rules[0]; string(got.Scope) != `{"path":"workspace/**"}` || got.Effects[0] != "write" {
		t.Fatalf("returned rule aliased store state: %+v", got)
	}
	if err := store.RevokeScopedRule("rule-1"); err != nil {
		t.Fatalf("RevokeScopedRule: %v", err)
	}
	if got := store.SecurityState().Rules; len(got) != 0 {
		t.Fatalf("rules after revoke = %+v, want none", got)
	}
	if err := store.RevokeScopedRule("rule-1"); err == nil {
		t.Fatal("revoking missing rule succeeded")
	}
}

func TestSecurityStateCompareAndSetRejectsStaleRevisionWithoutWriting(t *testing.T) {
	store := openSecurityStore(t, t.TempDir())
	defer store.Close()

	if err := store.SetApprovalModeAtRevision(0, ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalModeAtRevision(initial): %v", err)
	}
	if err := store.AddScopedRule(securityTestRule()); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	before := store.SecurityState()

	if err := store.SetApprovalModeAtRevision(0, ApprovalModeManual); !errors.Is(err, ErrSecurityRevisionConflict) {
		t.Fatalf("stale SetApprovalModeAtRevision error = %v, want ErrSecurityRevisionConflict", err)
	}
	if err := store.RevokeScopedRuleAtRevision("rule-1", 1); !errors.Is(err, ErrSecurityRevisionConflict) {
		t.Fatalf("stale RevokeScopedRuleAtRevision error = %v, want ErrSecurityRevisionConflict", err)
	}
	if got := store.SecurityState(); got.Revision != before.Revision || got.ApprovalMode != before.ApprovalMode || len(got.Rules) != len(before.Rules) {
		t.Fatalf("stale CAS changed security state: got %+v, before %+v", got, before)
	}

	if err := store.RevokeScopedRuleAtRevision("rule-1", before.Revision); err != nil {
		t.Fatalf("RevokeScopedRuleAtRevision(current): %v", err)
	}
	if got := store.SecurityState(); got.Revision != before.Revision+1 || len(got.Rules) != 0 {
		t.Fatalf("state after current-revision revoke = %+v", got)
	}
}

func TestAddScopedRuleAtRevisionComparesAndDeduplicates(t *testing.T) {
	store := openSecurityStore(t, t.TempDir())
	defer store.Close()

	rule := securityTestRule()
	rule.Origin = ScopedRuleOriginLegacyImport
	rule.SourceRuleID = "legacy_source_1"
	if added, err := store.AddScopedRuleAtRevision(rule, 0); err != nil || !added {
		t.Fatalf("AddScopedRuleAtRevision(initial) = %v, %v; want added", added, err)
	}
	if added, err := store.AddScopedRuleAtRevision(rule, 1); err != nil || added {
		t.Fatalf("AddScopedRuleAtRevision(duplicate) = %v, %v; want deduplicated", added, err)
	}
	if _, err := store.AddScopedRuleAtRevision(rule, 0); !errors.Is(err, ErrSecurityRevisionConflict) {
		t.Fatalf("AddScopedRuleAtRevision(stale) error = %v, want revision conflict", err)
	}

	conflicting := rule
	conflicting.Risk = "high"
	if _, err := store.AddScopedRuleAtRevision(conflicting, 1); !errors.Is(err, ErrScopedRuleExists) {
		t.Fatalf("AddScopedRuleAtRevision(ID conflict) error = %v, want duplicate ID", err)
	}
	if got := store.SecurityState(); got.Revision != 1 || len(got.Rules) != 1 || got.Rules[0].Risk != rule.Risk ||
		got.Rules[0].Origin != ScopedRuleOriginLegacyImport || got.Rules[0].SourceRuleID != rule.SourceRuleID {
		t.Fatalf("duplicate attempts changed state or lost import metadata: %+v", got)
	}
}

func TestSecurityStateRejectsInvalidMutations(t *testing.T) {
	store := openSecurityStore(t, t.TempDir())
	defer store.Close()
	for _, mode := range []ApprovalMode{"", "AUTO", "unknown"} {
		if err := store.SetApprovalMode(mode); err == nil {
			t.Errorf("SetApprovalMode(%q) succeeded", mode)
		}
	}
	for _, rule := range []ScopedRule{
		{},
		{ID: "rule-1", ToolID: "tool", Scope: json.RawMessage(`[]`), Risk: "high"},
		{ID: "rule-1", ToolID: "tool", Scope: json.RawMessage(`{`), Risk: "high"},
		{ID: strings.Repeat("r", 257), ToolID: "tool", Scope: json.RawMessage(`{}`), Risk: "low"},
		{ID: "rule-1", ToolID: " ", Scope: json.RawMessage(`{}`), Risk: "low"},
		{ID: "rule-1", ToolID: "tool", Scope: json.RawMessage(`{}`), Risk: " "},
		{ID: "rule-1", ToolID: "tool", Scope: json.RawMessage(strings.Repeat(" ", 64*1024+1)), Risk: "low"},
		{ID: "rule-1", ToolID: "tool", Scope: json.RawMessage(`{}`), Risk: "low", Effects: []string{" "}},
	} {
		if err := store.AddScopedRule(rule); err == nil {
			t.Errorf("AddScopedRule(%+v) succeeded", rule)
		}
	}
	if got := store.SecurityState(); got.Revision != 0 || got.ApprovalMode != ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("invalid mutations changed state: %+v", got)
	}
	rule := securityTestRule()
	if err := store.AddScopedRule(rule); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	if err := store.AddScopedRule(rule); err == nil {
		t.Fatal("duplicate AddScopedRule succeeded")
	}
	if got := store.SecurityState(); got.Revision != 1 || len(got.Rules) != 1 {
		t.Fatalf("duplicate mutation changed state: %+v", got)
	}
}

func openSecurityStore(t *testing.T, dir string) *Store {
	t.Helper()
	store, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func securityTestRule() ScopedRule {
	return ScopedRule{
		ID:        "rule-1",
		ToolID:    "goworker_fs_write",
		Scope:     json.RawMessage(`{"path":"workspace/**"}`),
		Risk:      "low",
		Effects:   []string{"write"},
		CreatedAt: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
	}
}
