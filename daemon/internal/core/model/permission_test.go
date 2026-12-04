package model

import (
	"context"
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-runtime/hitl"
)

// stubAsker 是 PermissionAsker 的测试替身：记录收到的请求，按预设应答。
type stubAsker struct {
	optionID string
	err      error
	got      []protocol.PermissionRequest
}

func (s *stubAsker) RequestPermission(_ context.Context, sessionID string, req protocol.PermissionRequest) (string, error) {
	req.SessionID = sessionID
	s.got = append(s.got, req)
	return s.optionID, s.err
}

func TestPermissionFromInterrupt_UsesToolNameAsTitle(t *testing.T) {
	req := &hitl.InterruptRequest{
		ID:         "req-1",
		ToolName:   "bash",
		Command:    "rm -rf build/",
		RiskReason: "destructive command",
	}
	got := PermissionFromInterrupt(req)

	if got.ToolCall.ToolCallID != "req-1" {
		t.Errorf("toolCallId = %q, want req-1", got.ToolCall.ToolCallID)
	}
	if got.ToolCall.Title != "bash" {
		t.Errorf("title = %q, want bash", got.ToolCall.Title)
	}
	// sessionID 留给 RequestPermission 填，翻译层不该自作主张。
	if got.SessionID != "" {
		t.Errorf("sessionID = %q, want empty (由 Reporter 填)", got.SessionID)
	}
}

func TestPermissionFromInterrupt_FallsBackToToolName(t *testing.T) {
	// 参数为空时标题仍为工具名。
	got := PermissionFromInterrupt(&hitl.InterruptRequest{ID: "req-2", ToolName: "mcp_write"})
	if got.ToolCall.Title != "mcp_write" {
		t.Errorf("title = %q, want mcp_write", got.ToolCall.Title)
	}
}

func TestPermissionFromInterrupt_OffersOnceAndAlwaysForPersistableBashRule(t *testing.T) {
	got := PermissionFromInterrupt(&hitl.InterruptRequest{
		ID:                      "req-3",
		ToolName:                "bash",
		Command:                 "ls",
		AllowAlways:             true,
		AllowAlwaysPersistable:  true,
		AllowAlwaysScopeTrusted: true,
	})
	if len(got.Options) != 3 {
		t.Fatalf("options = %d, want 3", len(got.Options))
	}
	if got.Options[0].Kind != "allow_once" || got.Options[1].Kind != "reject_once" || got.Options[2].Kind != "allow_always" {
		t.Errorf("option order = %+v, want allow_once, reject_once, allow_always", got.Options)
	}
}

func TestPermissionFromInterrupt_OffersNoAlwaysWithoutPersistableTrustedScope(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  hitl.InterruptRequest
	}{
		{
			name: "persistence unavailable",
			req: hitl.InterruptRequest{
				ToolName:                "bash",
				AllowAlways:             true,
				AllowAlwaysScopeTrusted: true,
			},
		},
		{
			name: "scope untrusted",
			req: hitl.InterruptRequest{
				ToolName:               "custom_write",
				AllowAlwaysKey:         "client-declared-key",
				AllowAlwaysPersistable: true,
			},
		},
		{
			name: "force human",
			req: hitl.InterruptRequest{
				ToolName:                "bash",
				AllowAlways:             true,
				AllowAlwaysPersistable:  true,
				AllowAlwaysScopeTrusted: true,
				ForceHITL:               true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := PermissionFromInterrupt(&tc.req)
			if len(got.Options) != 2 || got.Options[0].Kind != "allow_once" || got.Options[1].Kind != "reject_once" {
				t.Fatalf("options = %+v, want allow_once and reject_once only", got.Options)
			}
		})
	}
}

func TestPermissionFromInterrupt_OffersNoAlwaysForMCP(t *testing.T) {
	got := PermissionFromInterrupt(&hitl.InterruptRequest{ID: "req-3b", ToolName: "mcp_write"})
	if len(got.Options) != 2 {
		t.Fatalf("options = %d, want 2", len(got.Options))
	}
	for _, opt := range got.Options {
		if opt.Kind == "allow_always" {
			t.Fatalf("MCP option %q must not offer command-scoped always", opt.OptionID)
		}
	}
}

func TestPermissionFromInterrupt_DoesNotTrustExternalAllowAlwaysKey(t *testing.T) {
	got := PermissionFromInterrupt(&hitl.InterruptRequest{
		ID:             "req-3c",
		ToolName:       "mcp_write",
		AllowAlwaysKey: "mcp_filesystem_write",
	})
	if len(got.Options) != 2 {
		t.Fatalf("options = %d, want 2", len(got.Options))
	}
}

func TestPermissionFromInterrupt_OffersAlwaysForTrustedPersistableExternalScope(t *testing.T) {
	got := PermissionFromInterrupt(&hitl.InterruptRequest{
		ID:                      "req-3d",
		ToolName:                "mcp_write",
		AllowAlwaysKey:          "mcp_filesystem_write",
		AllowAlwaysPersistable:  true,
		AllowAlwaysScopeTrusted: true,
	})
	if len(got.Options) != 3 || got.Options[2].Kind != "allow_always" {
		t.Fatalf("options = %+v, want allow_always after once/reject", got.Options)
	}
}

func TestPermissionFromInterrupt_UsesCapabilitiesAcrossToolKinds(t *testing.T) {
	cases := []struct {
		name        string
		req         hitl.InterruptRequest
		wantOptions int
	}{
		{
			name: "bash capability",
			req: hitl.InterruptRequest{
				ToolName: "bash", AllowAlways: true, AllowAlwaysPersistable: true, AllowAlwaysScopeTrusted: true,
			},
			wantOptions: 3,
		},
		{name: "mcp without capability", req: hitl.InterruptRequest{ToolName: "mcp_write"}, wantOptions: 2},
		{
			name:        "external key without trusted scope",
			req:         hitl.InterruptRequest{ToolName: "sys_notify", AllowAlwaysKey: "sys_notify"},
			wantOptions: 2,
		},
		{
			name:        "custom key without trusted scope",
			req:         hitl.InterruptRequest{ToolName: "custom_write", AllowAlwaysKey: "custom-write"},
			wantOptions: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := PermissionFromInterrupt(&tc.req)
			if len(got.Options) != tc.wantOptions {
				t.Fatalf("options = %d, want %d: %+v", len(got.Options), tc.wantOptions, got.Options)
			}
		})
	}
}

func TestDecisionFromOption_AllowAlwaysApprovesAlways(t *testing.T) {
	got := DecisionFromOption("req-4a", hitlOptionAllowAlways)
	if got.Type != hitl.DecisionApproveAlways {
		t.Errorf("type = %q, want approve_always", got.Type)
	}
}

func TestDecisionFromOption_AllowApproves(t *testing.T) {
	got := DecisionFromOption("req-4", hitlOptionAllow)
	if got.Type != hitl.DecisionApprove {
		t.Errorf("type = %q, want approve", got.Type)
	}
	if got.InterruptID != "req-4" {
		t.Errorf("interruptID = %q, want req-4", got.InterruptID)
	}
}

func TestDecisionFromOption_RejectsAndNeverFailsOpen(t *testing.T) {
	// 这张表是安全边界：任何非 allow 的输入都必须落到明确的 reject。
	// hitl 中间件的 switch 没有 default 分支，零值 DecisionType("") 会穿透
	// 全部 case 落到末尾的空 MiddlewareResponse —— 那是放行。
	for _, optionID := range []string{hitlOptionReject, "", "unknown-option", "reject_always"} {
		t.Run(optionID, func(t *testing.T) {
			got := DecisionFromOption("req-5", optionID)
			if got.Type != hitl.DecisionReject {
				t.Errorf("optionID %q → type %q, want reject（fail-closed）", optionID, got.Type)
			}
		})
	}
}

func TestDecideViaACP_AsksAndTranslates(t *testing.T) {
	asker := &stubAsker{optionID: hitlOptionAllow}
	decide := DecideViaACP(context.Background(), asker, "sess-1")

	got := decide(&hitl.InterruptRequest{ID: "req-6", ToolName: "bash", Command: "ls"})

	if got.Type != hitl.DecisionApprove {
		t.Errorf("type = %q, want approve", got.Type)
	}
	if len(asker.got) != 1 {
		t.Fatalf("请求数 = %d, want 1", len(asker.got))
	}
	// sessionID 必须由 asker 收到，否则请求发不出去。
	if asker.got[0].SessionID != "sess-1" {
		t.Errorf("sessionID = %q, want sess-1", asker.got[0].SessionID)
	}
}

func TestDecideViaACP_ErrorRejectsInsteadOfAllowing(t *testing.T) {
	// 问不到人（连接断开/session 取消）绝不能默认放行。
	asker := &stubAsker{err: errors.New("connection closed")}
	decide := DecideViaACP(context.Background(), asker, "sess-2")

	got := decide(&hitl.InterruptRequest{ID: "req-7", ToolName: "bash", Command: "rm -rf /"})

	if got.Type != hitl.DecisionReject {
		t.Errorf("type = %q, want reject（出错即拒绝）", got.Type)
	}
}
