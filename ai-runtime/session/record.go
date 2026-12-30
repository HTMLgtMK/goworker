package session

import (
	"encoding/json"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
)

// 本文件定义 jsonl 记录的类型化模型。每种记录独立 struct（按 kind 区分），
// Record 按 kind 持有对应字段组，序列化时展平为磁盘单行（与旧聚合格式完全兼容）。

// 记录类型。
const (
	kindMsg             = "msg"
	kindCompact         = "compact"
	kindHead            = "head"
	kindCheckpoint      = "checkpoint"
	kindCursor          = "cursor"
	kindMetadata        = "metadata"
	kindWorkspace       = "workspace" // 工作目录声明，读取时采用最后一条
	kindArchived        = "archived"  // 不可逆的归档终态标记
	kindGreeting        = "greeting"
	kindTitle           = "title"            // 标题状态，读取时采用最后一条
	kindSecurityState   = "security_state"   // session 审批模式状态
	kindSecurityRule    = "security_rule"    // session scoped rule grant/revoke event
	kindSecurityInvalid = "security_invalid" // 内部 fail-closed replay sentinel; never serialized
)

// msgFields 真实消息（含 compact 时的保留段副本）。
type msgFields struct {
	ID            string                     `json:"id,omitempty"`
	Parent        string                     `json:"parent,omitempty"`
	Role          string                     `json:"role,omitempty"`
	Content       string                     `json:"content,omitempty"`
	ToolCalls     []core.ToolCall            `json:"tool_calls,omitempty"`
	ToolCallID    string                     `json:"tool_call_id,omitempty"`
	Thinking      string                     `json:"thinking,omitempty"`
	Custom        map[string]json.RawMessage `json:"custom,omitempty"`
	InputMetadata *core.InputMetadata        `json:"input_metadata,omitempty"`
	CloneOf       string                     `json:"clone_of,omitempty"` // 副本标记：从哪个原消息复制而来
	CreatedAt     time.Time                  `json:"created_at"`
}

// compactFields 摘要节点。
type compactFields struct {
	ID          string    `json:"id,omitempty"`
	Parent      string    `json:"parent,omitempty"`
	Summary     string    `json:"summary,omitempty"`
	CoveredFrom string    `json:"covered_from,omitempty"`
	CoveredTo   string    `json:"covered_to,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// headFields 当前尾节点（无 id/parent，tail 指向生效节点）。
type headFields struct {
	Tail      string    `json:"tail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// checkpointFields rewind 锚点。
type checkpointFields struct {
	ID        string    `json:"id,omitempty"`
	At        string    `json:"at,omitempty"`
	Preview   string    `json:"preview,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// cursorFields 固化游标（无 id/parent）。
type cursorFields struct {
	MsgID     string    `json:"msg_id,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// metadataFields identifies the logical session independently from its current head.
// It is written once at the beginning of a session JSONL file and survives archive/compact.
type metadataFields struct {
	SessionID string            `json:"session_id"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt *time.Time        `json:"updated_at,omitempty"`
	Values    map[string]string `json:"metadata,omitempty"`
}

// workspaceFields 保存工作目录声明。重复追加时取最后一条，旧记录保持不变。
type workspaceFields struct {
	Path      string    `json:"path,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// archivedFields 保存归档终态标记。会话数据不搬移，归档后只读。
type archivedFields struct {
	CreatedAt time.Time `json:"created_at"`
}

// TitleState 是最后一条 title 记录的只读视图。旧记录中的 source/state 仅作为未知字段兼容读取，不再暴露业务状态。
type TitleState struct {
	Title     string    `json:"title,omitempty"`
	Version   uint64    `json:"titleVersion,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// GreetingState is immutable session metadata, never a conversation node.
type GreetingState struct {
	Text        string    `json:"text"`
	Suggestions []string  `json:"suggestions"`
	GeneratedAt time.Time `json:"generated_at"`
	Source      string    `json:"source"`
}

// ApprovalMode identifies how a session routes tool approvals.
type ApprovalMode string

const (
	ApprovalModeManual      ApprovalMode = "manual"
	ApprovalModeAcceptEdits ApprovalMode = "accept_edits"
	ApprovalModeAuto        ApprovalMode = "auto"
)

const (
	ScopedRuleOriginManual       = "manual"
	ScopedRuleOriginLegacyImport = "legacy_import"
)

// ScopedRule is an opaque, session-local authorization scope. The security engine
// owns its interpretation; the session store only validates and persists its shape.
type ScopedRule struct {
	ID           string          `json:"id"`
	ToolID       string          `json:"tool_id"`
	Scope        json.RawMessage `json:"scope"`
	Risk         string          `json:"risk"`
	Effects      []string        `json:"effects,omitempty"`
	Origin       string          `json:"origin,omitempty"`
	SourceRuleID string          `json:"source_rule_id,omitempty"`
	CreatedAt    time.Time       `json:"created_at,omitempty"`
}

// SecurityState is the latest replayed session approval mode and active scoped rules.
type SecurityState struct {
	ApprovalMode ApprovalMode `json:"approval_mode"`
	Revision     uint64       `json:"revision"`
	Rules        []ScopedRule `json:"rules,omitempty"`
}

type securityStateFields struct {
	Version      uint16       `json:"version"`
	Revision     uint64       `json:"revision"`
	ApprovalMode ApprovalMode `json:"approval_mode"`
	CreatedAt    time.Time    `json:"created_at"`
}

type securityRuleFields struct {
	Version      uint16          `json:"version"`
	Revision     uint64          `json:"revision"`
	Action       string          `json:"action"`
	RuleID       string          `json:"rule_id,omitempty"`
	ToolID       string          `json:"tool_id,omitempty"`
	Scope        json.RawMessage `json:"scope,omitempty"`
	Risk         string          `json:"risk,omitempty"`
	Effects      []string        `json:"effects,omitempty"`
	Origin       string          `json:"origin,omitempty"`
	SourceRuleID string          `json:"source_rule_id,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
}

type TitleUpdated struct {
	Title        string `json:"title"`
	TitleVersion uint64 `json:"titleVersion"`
	Source       string `json:"source"`
}

// Record 是 jsonl 记录的统一视图：kind 判别 + 对应类型的字段组。
// 磁盘格式保持扁平单行，序列化/反序列化见 MarshalJSON/UnmarshalJSON。
type Record struct {
	Kind string `json:"kind"`

	Evidence *EvidenceProvenance
	Msg      *msgFields           // kind == kindMsg（含副本）
	Comp     *compactFields       // kind == kindCompact
	Head     *headFields          // kind == kindHead
	CK       *checkpointFields    // kind == kindCheckpoint
	Cur      *cursorFields        // kind == kindCursor
	Meta     *metadataFields      // kind == kindMetadata
	Ws       *workspaceFields     // kind == kindWorkspace
	Arc      *archivedFields      // kind == kindArchived
	Greeting *GreetingState       // kind == kindGreeting
	Title    *TitleState          // kind == kindTitle
	Security *securityStateFields // kind == kindSecurityState
	Rule     *securityRuleFields  // kind == kindSecurityRule
}

// NodeID 返回节点 id（msg/compact/checkpoint 有，head/cursor 无则空串）。
func (r Record) NodeID() string {
	switch r.Kind {
	case kindMsg:
		if r.Msg != nil {
			return r.Msg.ID
		}
	case kindCompact:
		if r.Comp != nil {
			return r.Comp.ID
		}
	case kindCheckpoint:
		if r.CK != nil {
			return r.CK.ID
		}
	}
	return ""
}

// ParentID 返回 parent 引用（仅 msg/compact 有语义）。
func (r Record) ParentID() string {
	switch r.Kind {
	case kindMsg:
		if r.Msg != nil {
			return r.Msg.Parent
		}
	case kindCompact:
		if r.Comp != nil {
			return r.Comp.Parent
		}
	}
	return ""
}

// Created 返回记录创建时间。
func (r Record) Created() time.Time {
	switch r.Kind {
	case kindMsg:
		if r.Msg != nil {
			return r.Msg.CreatedAt
		}
	case kindCompact:
		if r.Comp != nil {
			return r.Comp.CreatedAt
		}
	case kindHead:
		if r.Head != nil {
			return r.Head.CreatedAt
		}
	case kindCheckpoint:
		if r.CK != nil {
			return r.CK.CreatedAt
		}
	case kindCursor:
		if r.Cur != nil {
			return r.Cur.CreatedAt
		}
	case kindMetadata:
		if r.Meta != nil {
			return r.Meta.CreatedAt
		}
	case kindWorkspace:
		if r.Ws != nil {
			return r.Ws.CreatedAt
		}
	case kindArchived:
		if r.Arc != nil {
			return r.Arc.CreatedAt
		}
	case kindGreeting:
		if r.Greeting != nil {
			return r.Greeting.GeneratedAt
		}
	case kindTitle:
		if r.Title != nil {
			return r.Title.CreatedAt
		}
	case kindSecurityState:
		if r.Security != nil {
			return r.Security.CreatedAt
		}
	case kindSecurityRule:
		if r.Rule != nil {
			return r.Rule.CreatedAt
		}
	}
	return time.Time{}
}

// MarshalJSON flattens Record to the legacy-compatible single-line JSON format and key
// order. Adding a field requires updating its typed struct, flat struct, and marshal
// switch; adding a kind also requires updating unmarshal dispatch and Created().
// record_format_test.go guards against silently lost fields, kinds, or timestamps.
func (r Record) MarshalJSON() ([]byte, error) {
	type flat struct {
		Kind          string                     `json:"kind"`
		ID            string                     `json:"id,omitempty"`
		Parent        string                     `json:"parent,omitempty"`
		Summary       string                     `json:"summary,omitempty"`
		Role          string                     `json:"role,omitempty"`
		Content       string                     `json:"content,omitempty"`
		ToolCalls     []core.ToolCall            `json:"tool_calls,omitempty"`
		ToolCallID    string                     `json:"tool_call_id,omitempty"`
		Thinking      string                     `json:"thinking,omitempty"`
		Custom        map[string]json.RawMessage `json:"custom,omitempty"`
		InputMetadata *core.InputMetadata        `json:"input_metadata,omitempty"`
		Evidence      *EvidenceProvenance        `json:"evidence,omitempty"`
		CoveredFrom   string                     `json:"covered_from,omitempty"`
		CoveredTo     string                     `json:"covered_to,omitempty"`
		CloneOf       string                     `json:"clone_of,omitempty"`
		Tail          string                     `json:"tail,omitempty"`
		At            string                     `json:"at,omitempty"`
		Preview       string                     `json:"preview,omitempty"`
		MsgID         string                     `json:"msg_id,omitempty"`
		SessionID     string                     `json:"session_id,omitempty"`
		Metadata      map[string]string          `json:"metadata,omitempty"`
		UpdatedAt     *time.Time                 `json:"updated_at,omitempty"`
		Path          string                     `json:"path,omitempty"`
		Title         string                     `json:"title,omitempty"`
		TitleVersion  uint64                     `json:"titleVersion,omitempty"`
		Text          string                     `json:"text,omitempty"`
		Suggestions   []string                   `json:"suggestions,omitempty"`
		GeneratedAt   *time.Time                 `json:"generated_at,omitempty"`
		Source        string                     `json:"source,omitempty"`
		Version       uint16                     `json:"version,omitempty"`
		Revision      uint64                     `json:"revision,omitempty"`
		ApprovalMode  ApprovalMode               `json:"approval_mode,omitempty"`
		Action        string                     `json:"action,omitempty"`
		RuleID        string                     `json:"rule_id,omitempty"`
		ToolID        string                     `json:"tool_id,omitempty"`
		Scope         json.RawMessage            `json:"scope,omitempty"`
		Risk          string                     `json:"risk,omitempty"`
		Effects       []string                   `json:"effects,omitempty"`
		Origin        string                     `json:"origin,omitempty"`
		SourceRuleID  string                     `json:"source_rule_id,omitempty"`
		CreatedAt     time.Time                  `json:"created_at"`
	}

	f := flat{Kind: r.Kind, CreatedAt: r.Created()}
	switch r.Kind {
	case kindMsg:
		if r.Msg != nil {
			f.ID, f.Parent = r.Msg.ID, r.Msg.Parent
			f.Role, f.Content = r.Msg.Role, r.Msg.Content
			f.ToolCalls, f.ToolCallID, f.CloneOf = r.Msg.ToolCalls, r.Msg.ToolCallID, r.Msg.CloneOf
			f.Thinking, f.Custom = r.Msg.Thinking, r.Msg.Custom
			f.InputMetadata = r.Msg.InputMetadata
			if r.Msg.CloneOf == "" {
				f.Evidence = r.Evidence
			}
		}
	case kindCompact:
		if r.Comp != nil {
			f.ID, f.Parent = r.Comp.ID, r.Comp.Parent
			f.Summary, f.CoveredFrom, f.CoveredTo = r.Comp.Summary, r.Comp.CoveredFrom, r.Comp.CoveredTo
		}
	case kindHead:
		if r.Head != nil {
			f.Tail = r.Head.Tail
		}
	case kindCheckpoint:
		if r.CK != nil {
			f.ID, f.At, f.Preview = r.CK.ID, r.CK.At, r.CK.Preview
		}
	case kindCursor:
		if r.Cur != nil {
			f.MsgID = r.Cur.MsgID
		}
	case kindMetadata:
		if r.Meta != nil {
			f.SessionID = r.Meta.SessionID
			f.Metadata = r.Meta.Values
			f.UpdatedAt = r.Meta.UpdatedAt
		}
	case kindWorkspace:
		if r.Ws != nil {
			f.Path = r.Ws.Path
		}
	case kindGreeting:
		if r.Greeting != nil {
			f.Text, f.Suggestions, f.Source = r.Greeting.Text, r.Greeting.Suggestions, r.Greeting.Source
			f.GeneratedAt = &r.Greeting.GeneratedAt
		}
	case kindTitle:
		if r.Title != nil {
			f.Title = r.Title.Title
			f.TitleVersion = r.Title.Version
		}
	case kindSecurityState:
		if r.Security != nil {
			f.Version = r.Security.Version
			f.Revision = r.Security.Revision
			f.ApprovalMode = r.Security.ApprovalMode
		}
	case kindSecurityRule:
		if r.Rule != nil {
			f.Version = r.Rule.Version
			f.Revision = r.Rule.Revision
			f.Action = r.Rule.Action
			f.RuleID = r.Rule.RuleID
			f.ToolID = r.Rule.ToolID
			f.Scope = r.Rule.Scope
			f.Risk = r.Rule.Risk
			f.Effects = r.Rule.Effects
			f.Origin = r.Rule.Origin
			f.SourceRuleID = r.Rule.SourceRuleID
		}
	}
	return json.Marshal(f)
}

// UnmarshalJSON 先读 kind 再分发到对应字段组。json.Unmarshal 忽略多余 key，
// 因此旧文件里带"其他类型字段"的行也能正确解析到本类型。
func (r *Record) UnmarshalJSON(data []byte) error {
	*r = Record{}
	var probe struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	r.Kind = probe.Kind

	switch r.Kind {
	case kindMsg:
		var f msgFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		var evidence struct {
			Evidence *EvidenceProvenance `json:"evidence"`
		}
		if err := json.Unmarshal(data, &evidence); err != nil {
			return err
		}
		r.Msg = &f
		if f.CloneOf == "" {
			r.Evidence = evidence.Evidence
		} else {
			r.Evidence = nil
		}
	case kindCompact:
		var f compactFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Comp = &f
	case kindHead:
		var f headFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Head = &f
	case kindCheckpoint:
		var f checkpointFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.CK = &f
	case kindCursor:
		var f cursorFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Cur = &f
	case kindMetadata:
		var f metadataFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Meta = &f
	case kindWorkspace:
		var f workspaceFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Ws = &f
	case kindArchived:
		var f archivedFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Arc = &f
	case kindGreeting:
		var f GreetingState
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Greeting = &f
	case kindTitle:
		var f TitleState
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Title = &f
	case kindSecurityState:
		var f securityStateFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Security = &f
	case kindSecurityRule:
		var f securityRuleFields
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		r.Rule = &f
	}
	return nil
}

// ── 类型化构造函数 ──────────────────────────────────────────────────────

// newMsgRecord 构造消息记录（含 compact 副本，cloneOf 为空表示原始消息）。
func newMsgRecord(id, parent, role, content string, tc []core.ToolCall, toolCallID, cloneOf string, created time.Time) Record {
	return Record{
		Kind: kindMsg,
		Msg: &msgFields{
			ID: id, Parent: parent, Role: role, Content: content,
			ToolCalls: tc, ToolCallID: toolCallID, CloneOf: cloneOf, CreatedAt: created,
		},
	}
}

// newCompactRecord 构造摘要节点。
func newCompactRecord(id, parent, summary, from, to string, created time.Time) Record {
	return Record{
		Kind: kindCompact,
		Comp: &compactFields{ID: id, Parent: parent, Summary: summary, CoveredFrom: from, CoveredTo: to, CreatedAt: created},
	}
}

// newHeadRecord 构造 head 记录。
func newHeadRecord(tail string, created time.Time) Record {
	return Record{Kind: kindHead, Head: &headFields{Tail: tail, CreatedAt: created}}
}

// newCheckpointRecord 构造检查点记录。
func newCheckpointRecord(id, at, preview string, created time.Time) Record {
	return Record{Kind: kindCheckpoint, CK: &checkpointFields{ID: id, At: at, Preview: preview, CreatedAt: created}}
}

// newCursorRecord 构造游标记录。
func newCursorRecord(msgID string, created time.Time) Record {
	return Record{Kind: kindCursor, Cur: &cursorFields{MsgID: msgID, CreatedAt: created}}
}

// newMetadataRecord constructs the immutable logical session identity record.
func newMetadataRecord(sessionID string, created, updated time.Time, values map[string]string) Record {
	var updatedAt *time.Time
	if !updated.IsZero() {
		updatedAt = &updated
	}
	return Record{Kind: kindMetadata, Meta: &metadataFields{
		SessionID: sessionID,
		CreatedAt: created,
		UpdatedAt: updatedAt,
		Values:    cloneStringMap(values),
	}}
}

func cloneStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

// newWorkspaceRecord 构造 workspace 声明记录；重复声明时由读取方采用最后一条。
func newWorkspaceRecord(path string, created time.Time) Record {
	return Record{Kind: kindWorkspace, Ws: &workspaceFields{Path: path, CreatedAt: created}}
}

// newArchivedRecord 构造只读归档终态标记。
func newArchivedRecord(created time.Time) Record {
	return Record{Kind: kindArchived, Arc: &archivedFields{CreatedAt: created}}
}

func newTitleRecord(title string, created time.Time) Record {
	return Record{Kind: kindTitle, Title: &TitleState{Title: title, CreatedAt: created}}
}

func newSecurityStateRecord(revision uint64, mode ApprovalMode, created time.Time) Record {
	return Record{Kind: kindSecurityState, Security: &securityStateFields{
		Version: 1, Revision: revision, ApprovalMode: mode, CreatedAt: created,
	}}
}

func newSecurityRuleRecord(revision uint64, action string, rule ScopedRule, created time.Time) Record {
	return Record{Kind: kindSecurityRule, Rule: &securityRuleFields{
		Version: 1, Revision: revision, Action: action, RuleID: rule.ID,
		ToolID: rule.ToolID, Scope: append(json.RawMessage(nil), rule.Scope...),
		Risk: rule.Risk, Effects: append([]string(nil), rule.Effects...),
		Origin: rule.Origin, SourceRuleID: rule.SourceRuleID, CreatedAt: created,
	}}
}

// ── 记录与消息互转 ──────────────────────────────────────────────────────

func recordToMessage(r Record) core.Message {
	if r.Kind == kindCompact && r.Comp != nil {
		return core.Message{
			Role:      "system",
			Content:   r.Comp.Summary,
			MsgID:     r.Comp.ID,
			CreatedAt: r.Comp.CreatedAt,
		}
	}
	// msg 或 clone
	if r.Msg != nil {
		return core.Message{
			Role:       r.Msg.Role,
			Content:    r.Msg.Content,
			ToolCalls:  r.Msg.ToolCalls,
			ToolCallID: r.Msg.ToolCallID,
			Thinking: core.Thinking{
				Text: r.Msg.Thinking,
			},
			MsgID:         r.Msg.ID,
			CreatedAt:     r.Msg.CreatedAt,
			Custom:        r.Msg.Custom,
			InputMetadata: cloneInputMetadata(r.Msg.InputMetadata),
		}
	}
	return core.Message{}
}

func messageToRecord(m core.Message) Record {
	record := newMsgRecord(m.MsgID, "", m.Role, m.Content, m.ToolCalls, m.ToolCallID, "", m.CreatedAt)
	record.Msg.Thinking = m.Thinking.Text
	record.Msg.Custom = m.Custom
	record.Msg.InputMetadata = cloneInputMetadata(m.InputMetadata)
	return record
}

// cloneInputMetadata prevents a returned or caller-owned Message from
// changing the persisted provenance of an already committed record.
func cloneInputMetadata(metadata *core.InputMetadata) *core.InputMetadata {
	if metadata == nil {
		return nil
	}
	snapshot := *metadata
	return &snapshot
}

// isRealMessage 判断 Message 是否为真实对话消息（非 compact 摘要）。
// 摘要消息 Role=system 但非真实消息，靠 MsgID 前缀区分（compact 节点 id 以 s_ 开头，克隆以 m_ 开头）。
func isRealMessage(m core.Message) bool {
	if m.Role == "system" && len(m.MsgID) > 2 && m.MsgID[:2] == "s_" {
		return false
	}
	return true
}
