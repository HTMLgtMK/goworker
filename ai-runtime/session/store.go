// Package session 提供会话持久化的 jsonl 追加存储，支持 compact 树形组织与固化游标。
// 核心原则：纯追加，绝不改写旧行；ActiveView = 从 head 沿 parent 纯回溯。
package session

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
)

// Checkpoint 对外暴露的检查点摘要。
type Checkpoint struct {
	ID        string    `json:"id"`
	At        string    `json:"at"`
	Preview   string    `json:"preview"`
	CreatedAt time.Time `json:"created_at"`
}

// Metadata identifies one logical conversation. The identity is immutable for
// the lifetime of a JSONL file and is independent from its mutable head.
type Metadata struct {
	SessionID string            `json:"session_id"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt time.Time         `json:"updated_at,omitempty"`
	Values    map[string]string `json:"metadata,omitempty"`
	Workspace string            `json:"workspace,omitempty"`
}

// ErrStoreLocked 表示会话目录的跨进程文件锁已被占用，调用方可用 errors.Is 判定。
// 非 Unix 平台使用无锁实现，不返回此错误。
var ErrStoreLocked = errors.New("session: store is locked by another holder")

var (
	ErrStoreClosed          = errors.New("session: store is closed")
	ErrSessionArchived      = errors.New("session: archived session is read-only")
	ErrScopedRuleExists     = errors.New("session: scoped rule already exists")
	ErrScopedRuleMissing    = errors.New("session: scoped rule does not exist")
	ErrSecurityStateInvalid = errors.New("session: security state is invalid; refusing security mutations")
	ErrStorePoisoned        = errors.New("session: store is unusable after an uncertain append")
)

const securityPoisonMarker = ".security-state-poisoned"

// ErrSecurityRevisionConflict reports an optimistic write based on stale session state.
var ErrSecurityRevisionConflict = errors.New("session: security revision conflict")

// Store 管理会话的 jsonl 持久化存储。
type Store struct {
	mu sync.Mutex

	path string // 会话数据 jsonl 绝对路径（v2 名 <dir>/<basename>.jsonl 或兼容存量 current.jsonl，见 resolveDataFilePath）
	dir  string // 会话目录

	file *os.File // 追加写入句柄，Open 后保持打开
	lock *os.File // 跨进程文件锁句柄（flock on <dir>/lock，unix；非 unix 恒 nil）

	appendPoisoned bool
	appendBlocked  bool
	syncAppend     func() error // nil uses file.Sync; injectable for storage-failure tests

	recs                []Record // 全部记录（仅加载时填充，后续追加写文件不维护内存全量——但为了回溯便捷保留）
	metadata            Metadata
	evidenceIncarnation string
	titleVersion        uint64
	head                string // 当前 head 节点 id
	cursor              string // 固化游标指向的消息 id
}

// Open opens or creates dir with 0700 permissions, then acquires its nonblocking
// directory flock before reading data; contention fails with ErrStoreLocked. Session-shaped
// directories prefer the v2 <basename>.jsonl file and fall back to legacy current.jsonl;
// non-session directories keep the v1 filename. The lock is held until Close and its file
// must remain linked to avoid the inode-unlink race.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("session: create dir %s: %w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("session: restrict dir %s: %w", dir, err)
	}
	if err := restrictArchivePermissions(filepath.Join(dir, "archive")); err != nil {
		return nil, err
	}

	// 跨进程文件锁：目录就绪后、接触任何会话数据前持有。
	lock, err := acquireDirLock(dir)
	if err != nil {
		return nil, err
	}

	path := resolveDataFilePath(dir)

	// 加载已有记录（lastGoodEnd = 最后一条合法记录行末偏移，见 loadRecords）
	recs, lastGoodEnd, err := loadRecords(path)
	if err != nil {
		_ = releaseDirLock(lock)
		return nil, fmt.Errorf("session: load %s: %w", path, err)
	}

	// 以 append 模式打开文件句柄
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		_ = releaseDirLock(lock)
		return nil, fmt.Errorf("session: open file %s: %w", path, err)
	}
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		_ = releaseDirLock(lock)
		return nil, fmt.Errorf("session: restrict file %s: %w", path, err)
	}

	// Preserve a malformed tail when valid security history precedes it; otherwise
	// retain the legacy partial-tail repair without risking restoration of a grant.
	hasMalformedRecord := false
	hasSecurityHistory := false
	for _, rec := range recs {
		switch rec.Kind {
		case kindSecurityInvalid:
			hasMalformedRecord = true
		case kindSecurityState, kindSecurityRule:
			hasSecurityHistory = true
		}
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		_ = releaseDirLock(lock)
		return nil, fmt.Errorf("session: stat file %s: %w", path, err)
	}
	malformedTail := hasMalformedRecord && info.Size() > lastGoodEnd
	preserveMalformedTail := malformedTail && hasSecurityHistory
	if info.Size() > lastGoodEnd && !preserveMalformedTail {
		if truncErr := f.Truncate(lastGoodEnd); truncErr != nil {
			f.Close()
			_ = releaseDirLock(lock)
			return nil, fmt.Errorf("session: repair partial tail %s: %w", path, truncErr)
		}
		if syncErr := f.Sync(); syncErr != nil {
			f.Close()
			_ = releaseDirLock(lock)
			return nil, fmt.Errorf("session: sync repaired tail %s: %w", path, syncErr)
		}
		slog.Warn("session: repaired partial tail", "path", path, "offset", lastGoodEnd)
	}

	poisoned, err := securityAppendPoisoned(dir)
	if err != nil {
		_ = f.Close()
		_ = releaseDirLock(lock)
		return nil, fmt.Errorf("session: check security poison marker: %w", err)
	}

	metadata, hasMetadata := metadataFromRecords(recs)
	needsMetadata := !hasMetadata || metadata.SessionID == ""
	if needsMetadata {
		var content []byte
		if data, readErr := os.ReadFile(path); readErr == nil {
			content = data
		}
		firstID := firstNodeID(recs)
		createdAt := time.Now()
		metadata = Metadata{
			SessionID: legacySessionID(firstID, content),
			CreatedAt: createdAt,
			UpdatedAt: createdAt,
		}
		if firstID == "" && len(content) == 0 {
			metadata.SessionID = NewSessionID()
		}
	}

	s := &Store{
		path:           path,
		dir:            dir,
		file:           f,
		appendPoisoned: poisoned,
		appendBlocked:  preserveMalformedTail,
		recs:           recs,
		metadata:       metadata,
		titleVersion:   titleFromRecords(recs).Version,
	}
	if needsMetadata {
		// Metadata is append-only and written exactly once. Old files are
		// migrated in place so subsequent archive/reopen operations retain the
		// same logical identity.
		metadataRec := newMetadataRecord(metadata.SessionID, metadata.CreatedAt, metadata.UpdatedAt, metadata.Values)
		if err := s.appendRecord(metadataRec); err != nil {
			_ = f.Close()
			_ = releaseDirLock(lock)
			return nil, fmt.Errorf("session: persist metadata: %w", err)
		}
		s.recs = append(s.recs, metadataRec)
	}
	// 全部失败路径已走完，锁句柄移交 Store（Close 时经 releaseLockLocked 释放）。
	s.lock = lock

	// 扫描最后出现的 head / cursor
	for i := len(s.recs) - 1; i >= 0; i-- {
		r := s.recs[i]
		if s.head == "" && r.Kind == kindHead && r.Head != nil {
			s.head = r.Head.Tail
		}
		if s.cursor == "" && r.Kind == kindCursor && r.Cur != nil {
			s.cursor = r.Cur.MsgID
		}
		if s.head != "" && s.cursor != "" {
			break
		}
	}

	return s, nil
}

// Close 关闭文件句柄并释放目录文件锁，释放资源。对未持锁/已关闭的 Store 幂等。
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file != nil {
		if err := s.file.Sync(); err != nil {
			slog.Warn("session: sync on close failed", "err", err)
		}
		if err := s.file.Close(); err != nil {
			_ = s.releaseLockLocked()
			return fmt.Errorf("session: close file: %w", err)
		}
		s.file = nil
	}
	if err := s.releaseLockLocked(); err != nil {
		return err
	}
	return nil
}

// releaseLockLocked 释放目录文件锁（LOCK_UN）并关闭锁句柄，调用方必须持有
// s.mu。幂等：lock 为 nil（未持锁、非 unix 无锁桩或已释放）时为 no-op。
func (s *Store) releaseLockLocked() error {
	if s.lock == nil {
		return nil
	}
	err := releaseDirLock(s.lock)
	s.lock = nil
	if err != nil {
		return fmt.Errorf("session: release lock: %w", err)
	}
	return nil
}

// Head 返回当前 head 节点 id（空会话返回空串）。只读访问器，供会话清单等
// 外部扫描方识别当前活动会话，无需接触 recs 内部。
func (s *Store) Head() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head
}

// SessionID returns the immutable logical identity of this session. It must
// not be inferred from Head: compact, rewind, and message appends replace the
// head while the session resource remains the same.
func (s *Store) SessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.metadata.SessionID
}

// Metadata returns a copy of the immutable session metadata.
func (s *Store) Metadata() Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.metadata
}

// ActiveView 从 head 沿 parent 回溯，构建当前活跃视图。
// compact 节点在视图里转为一条 Role="system" 的摘要消息。
func (s *Store) ActiveView() []core.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return buildActiveView(s.recs, s.head)
}

// SnapshotActiveView captures the current append-only history boundary without
// materializing messages until a reader needs them. Later commits, compaction
// or rewind cannot change the captured head or existing records.
func (s *Store) SnapshotActiveView() func() []core.Message {
	s.mu.Lock()
	recs, head := s.recs[:len(s.recs):len(s.recs)], s.head
	s.mu.Unlock()
	return func() []core.Message { return buildActiveView(recs, head) }
}

// Commit 将一批消息追加落盘。已存在的 id 跳过（幂等）。
// 新消息链到当前 head 后，返回实际落盘的消息（补充了 id/时间戳）。
// OriginalMessages returns recorded messages without compact-created copies.
func (s *Store) OriginalMessages() []core.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	var messages []core.Message
	for _, rec := range s.recs {
		if rec.Kind == kindMsg && rec.Msg != nil && rec.Msg.CloneOf == "" {
			messages = append(messages, recordToMessage(rec))
		}
	}
	return messages
}

func (s *Store) Commit(msgs []core.Message) ([]core.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitLocked(msgs, nil, "")
}

func (s *Store) commitWithEvidence(msgs []core.Message, provenance EvidenceProvenance, inputMsgID string) ([]core.Message, error) {
	if provenance.OwnerID == "" || provenance.IncarnationID == "" || provenance.Source == "" || inputMsgID == "" {
		return nil, errors.New("session: invalid evidence provenance")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitEvidenceLocked(msgs, provenance, inputMsgID)
}

func (s *Store) commitEvidenceLocked(msgs []core.Message, provenance EvidenceProvenance, inputMsgID string) ([]core.Message, error) {
	if provenance.OwnerID == "" || provenance.IncarnationID == "" || provenance.Source == "" || inputMsgID == "" {
		return nil, errors.New("session: invalid evidence provenance")
	}
	return s.commitLocked(msgs, &provenance, inputMsgID)
}

// CommitAdmittedInput commits a run's messages while attaching evidence only to
// the exact newly committed user input authorized by its opaque run grant.
func (s *Store) CommitAdmittedInput(msgs []core.Message, inputMsgID string, authority memory.Authority, grant memory.RunGrant) ([]core.Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if inputMsgID == "" {
		committed, err := s.commitLocked(msgs, nil, "")
		return committed, false, err
	}
	if !authority.AllowsEvidence(grant, s.metadata.SessionID) {
		committed, err := s.commitLocked(msgs, nil, "")
		return committed, false, err
	}
	incarnation, err := s.ensureEvidenceIncarnationLocked()
	if err != nil {
		return nil, false, err
	}
	owner, source, ok := authority.ValidateEvidenceGrant(grant, s.metadata.SessionID, incarnation)
	if !ok {
		committed, err := s.commitLocked(msgs, nil, "")
		return committed, false, err
	}
	provenance := EvidenceProvenance{OwnerID: string(owner), IncarnationID: incarnation, Source: string(source), Eligible: true}
	committed, err := s.commitEvidenceLocked(msgs, provenance, inputMsgID)
	for _, msg := range committed {
		if msg.MsgID == inputMsgID && msg.Role == "user" {
			return committed, true, err
		}
	}
	return committed, false, err
}

func (s *Store) commitLocked(msgs []core.Message, provenance *EvidenceProvenance, evidenceMsgID string) ([]core.Message, error) {
	var committed []core.Message
	prev := s.head
	for i := range msgs {
		m := msgs[i]
		if m.MsgID == "" {
			slog.Warn("session: commit message without MsgID, skipping", "role", m.Role, "content_preview", truncate(m.Content, 40))
			continue
		}
		// 幂等去重：检查 id 是否已存在于内存记录中
		if s.hasID(m.MsgID) {
			slog.Debug("session: skip duplicate msg id", "id", m.MsgID)
			// 跳过重复，但仍需更新 prev 以保持链式结构（重复消息的 parent 指向它原本的前驱）
			// 注意：这里不做 parent 链的重新挂接，因为场景是同一批消息重复提交。
			// 跳过整个重复消息，prev 保持不变。
			continue
		}

		now := time.Now()
		if m.CreatedAt.IsZero() {
			m.CreatedAt = now
		}

		rec := messageToRecord(m)
		rec.Msg.Parent = prev
		rec.Msg.CreatedAt = now
		if provenance != nil && m.MsgID == evidenceMsgID && m.Role == "user" {
			copy := *provenance
			rec.Evidence = &copy
		}

		if err := s.appendRecord(rec); err != nil {
			return committed, fmt.Errorf("session: commit msg %s: %w", m.MsgID, err)
		}

		// 追加 head 记录
		headRec := newHeadRecord(m.MsgID, now)
		if err := s.appendRecord(headRec); err != nil {
			return committed, fmt.Errorf("session: commit head for %s: %w", m.MsgID, err)
		}

		s.recs = append(s.recs, rec, headRec)
		s.head = m.MsgID
		prev = m.MsgID
		committed = append(committed, m)
	}
	return committed, nil
}

// Compact 在 covered_from..covered_to 活跃路径连续段上做折叠。
// 追加 compact 摘要节点 + 保留段副本（新 id），head 移到最后副本，同时映射游标。
func (s *Store) Compact(coveredFrom, coveredTo, summary string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.head == "" {
		return fmt.Errorf("session: cannot compact empty session")
	}

	// 构建当前活跃路径的 id 有序列表 + parent 映射
	activeIDs, parentOf := s.activePathIDs()
	if len(activeIDs) == 0 {
		return fmt.Errorf("session: empty active path")
	}

	// 定位 covered 段在活跃路径中的位置
	fromIdx := -1
	toIdx := -1
	for i, id := range activeIDs {
		if id == coveredFrom {
			fromIdx = i
		}
		if id == coveredTo {
			toIdx = i
		}
	}
	_ = parentOf // 保留接口完整性，后续 rewind 分支检测可能用到
	if fromIdx < 0 || toIdx < 0 || fromIdx > toIdx {
		return fmt.Errorf("session: compact range [%s, %s] not found on active path or out of order", coveredFrom, coveredTo)
	}

	// covered 段前驱（compact 节点的 parent）
	compactParent := ""
	if fromIdx > 0 {
		compactParent = activeIDs[fromIdx-1]
	}

	// 保留段：covered_to 之后到 head 的活跃消息
	retainIDs := activeIDs[toIdx+1:]

	// 构建 id -> record 映射（从内存）
	byID := make(map[string]Record, len(s.recs))
	for _, r := range s.recs {
		if r.Kind == kindMsg || r.Kind == kindCompact {
			byID[r.NodeID()] = r
		}
	}

	// 生成 compact 节点 id（确定性：s_<coveredTo>）
	compactID := "s_" + coveredTo
	now := time.Now()

	// 追加 compact 节点
	compactRec := newCompactRecord(compactID, compactParent, summary, coveredFrom, coveredTo, now)
	if err := s.appendRecord(compactRec); err != nil {
		return fmt.Errorf("session: append compact record: %w", err)
	}
	s.recs = append(s.recs, compactRec)

	// 复制保留段，挂到 compact 节点下
	cloneMap := make(map[string]string) // 原 id → 克隆 id
	prevClone := compactID
	for _, origID := range retainIDs {
		orig, ok := byID[origID]
		if !ok || orig.Msg == nil {
			// 保留段只应含真实消息；id 找不到或混入 compact 节点都跳过（防御）
			slog.Warn("session: retain id not found or not a msg", "id", origID)
			continue
		}
		cloneID := NewMsgID()
		cloneRec := newMsgRecord(cloneID, prevClone, orig.Msg.Role, orig.Msg.Content,
			orig.Msg.ToolCalls, orig.Msg.ToolCallID, origID, now)
		cloneRec.Msg.Thinking = orig.Msg.Thinking
		cloneRec.Msg.Custom = orig.Msg.Custom
		cloneRec.Msg.InputMetadata = cloneInputMetadata(orig.Msg.InputMetadata)
		if err := s.appendRecord(cloneRec); err != nil {
			return fmt.Errorf("session: append clone %s: %w", cloneID, err)
		}
		s.recs = append(s.recs, cloneRec)
		cloneMap[origID] = cloneID
		prevClone = cloneID
	}

	// 游标映射
	s.remapCursor(retainIDs, cloneMap, prevClone, activeIDs)

	// head 移到最后副本（如果无保留段则移到 compact 节点）
	newHead := compactID
	if prevClone != compactID {
		newHead = prevClone
	}

	headRec := newHeadRecord(newHead, now)
	if err := s.appendRecord(headRec); err != nil {
		return fmt.Errorf("session: append head after compact: %w", err)
	}
	s.recs = append(s.recs, headRec)
	s.head = newHead

	return nil
}

// SetHead 将 head 移到指定 id（rewind 操作）。
func (s *Store) SetHead(atID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	headRec := newHeadRecord(atID, now)
	if err := s.appendRecord(headRec); err != nil {
		return fmt.Errorf("session: set head to %s: %w", atID, err)
	}
	s.recs = append(s.recs, headRec)
	s.head = atID
	return nil
}

// Checkpoint 在当前位置打检查点（at = 当前 head）。
func (s *Store) Checkpoint(preview string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.head == "" {
		return fmt.Errorf("session: cannot checkpoint empty session")
	}

	now := time.Now()
	ckID := "ck_" + s.head
	rec := newCheckpointRecord(ckID, s.head, preview, now)
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: append checkpoint: %w", err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// Checkpoints 返回检查点列表，按记录追加顺序倒序（最新在前）。
// limit > 0 时最多返回最近 limit 个；limit <= 0 返回全部。
func (s *Store) Checkpoints(limit int) []Checkpoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	return checkpointsFromRecords(s.recs, limit)
}

// PendingAfterCursor 返回活跃路径上 cursor 之后（不含 cursor 自身）的真实消息。
// cursor 不在活跃路径 → 返回全量活跃真实消息（兜底）。
func (s *Store) PendingAfterCursor() []core.Message {
	s.mu.Lock()
	defer s.mu.Unlock()

	active := s.activeViewLocked()
	if len(active) == 0 {
		return nil
	}

	// 找出活跃路径上所有真实消息（非 compact 摘要）
	type indexedMsg struct {
		idx int
		msg core.Message
	}
	var realMsgs []indexedMsg
	for i, m := range active {
		if m.MsgID != "" && isRealMessage(m) {
			realMsgs = append(realMsgs, indexedMsg{idx: i, msg: m})
		}
	}

	if s.cursor == "" {
		// 无游标 → 全量
		var out []core.Message
		for _, im := range realMsgs {
			out = append(out, im.msg)
		}
		return out
	}

	// 找 cursor 在活跃路径中的位置
	cursorIdx := -1
	for i, im := range realMsgs {
		if im.msg.MsgID == s.cursor {
			cursorIdx = i
			break
		}
	}

	if cursorIdx < 0 {
		// cursor 不在活跃路径 → 全量兜底
		var out []core.Message
		for _, im := range realMsgs {
			out = append(out, im.msg)
		}
		return out
	}

	// cursor 之后的消息
	var out []core.Message
	for _, im := range realMsgs[cursorIdx+1:] {
		out = append(out, im.msg)
	}
	return out
}

// AdvanceCursor 将固化游标推进到指定 id。
func (s *Store) AdvanceCursor(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	rec := newCursorRecord(id, now)
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: advance cursor to %s: %w", id, err)
	}
	s.recs = append(s.recs, rec)
	s.cursor = id
	return nil
}

// ── workspace / archived 声明 ──────────────────────────────────────────

// DeclareWorkspace appends a non-empty workspace declaration; the latest record wins,
// while prior rows remain unchanged. Empty paths are rejected: absence of a declaration
// is represented by no record, not by an empty row that would shadow the last valid path.
func (s *Store) DeclareWorkspace(path string) error {
	if path == "" {
		return fmt.Errorf("session: declare workspace: empty path")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := newWorkspaceRecord(path, time.Now())
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: declare workspace %s: %w", path, err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// Workspace 返回最后一条 workspace 记录声明的路径（last-wins）；从未声明返回
// 空串。锁内 O(n) 扫描——调用方是会话清单等低频路径，不值得为它维护一份
// 常驻缓存字段（取舍：追加面零成本、读面 O(n)）。
func (s *Store) Workspace() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return workspaceFromRecords(s.recs)
}

// MarkArchived appends the irreversible, read-only terminal marker once. Repeated calls
// are no-ops, preserving the first timestamp and making migration retries idempotent.
// The check and append run under s.mu; the directory flock excludes other processes,
// closing the check-then-append race.
func (s *Store) MarkArchived() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if archivedFromRecords(s.recs) {
		return nil
	}
	rec := newArchivedRecord(time.Now())
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: mark archived: %w", err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// Archived 报告会话是否已有 archived 记录，是只读执法的数据源：
// prompt 命中终态标记走既有只读拒写路径（重启后依然拒写）。
func (s *Store) Archived() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return archivedFromRecords(s.recs)
}

// SetApprovalMode appends a versioned session approval mode record.
func (s *Store) SetApprovalMode(mode ApprovalMode) error {
	if !validApprovalMode(mode) {
		return fmt.Errorf("session: invalid approval mode %q", mode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return ErrSessionArchived
	}
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.appendPoisoned {
		return ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return ErrSecurityStateInvalid
	}
	if state.Revision == ^uint64(0) {
		return fmt.Errorf("session: security revision exhausted")
	}
	rec := newSecurityStateRecord(state.Revision+1, mode, time.Now())
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: persist approval mode: %w", err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// SetApprovalModeAtRevision appends a mode change only if expectedRevision is current.
func (s *Store) SetApprovalModeAtRevision(expectedRevision uint64, mode ApprovalMode) error {
	if !validApprovalMode(mode) {
		return fmt.Errorf("session: invalid approval mode %q", mode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return ErrSessionArchived
	}
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.appendPoisoned {
		return ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return ErrSecurityStateInvalid
	}
	if state.Revision != expectedRevision {
		return ErrSecurityRevisionConflict
	}
	if state.Revision == ^uint64(0) {
		return fmt.Errorf("session: security revision exhausted")
	}
	rec := newSecurityStateRecord(state.Revision+1, mode, time.Now())
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: persist approval mode: %w", err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// AddScopedRule appends a validated session-only authorization grant.
func (s *Store) AddScopedRule(rule ScopedRule) error {
	if err := validateScopedRule(rule); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return ErrSessionArchived
	}
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.appendPoisoned {
		return ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return ErrSecurityStateInvalid
	}
	for _, existing := range state.Rules {
		if existing.ID == rule.ID {
			return ErrScopedRuleExists
		}
	}
	if state.Revision == ^uint64(0) {
		return fmt.Errorf("session: security revision exhausted")
	}
	rule = cloneScopedRule(rule)
	rule.CreatedAt = time.Now()
	rec := newSecurityRuleRecord(state.Revision+1, "grant", rule, rule.CreatedAt)
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: persist scoped rule %s: %w", rule.ID, err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// AddScopedRuleAtRevision appends a grant only if expectedRevision is current.
// An equivalent existing ID is an idempotent retry and does not advance revision.
func (s *Store) AddScopedRuleAtRevision(rule ScopedRule, expectedRevision uint64) (bool, error) {
	if err := validateScopedRule(rule); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return false, ErrSessionArchived
	}
	if s.file == nil {
		return false, ErrStoreClosed
	}
	if s.appendPoisoned {
		return false, ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return false, ErrSecurityStateInvalid
	}
	if state.Revision != expectedRevision {
		return false, ErrSecurityRevisionConflict
	}
	for _, existing := range state.Rules {
		if existing.ID != rule.ID {
			continue
		}
		if existing.ToolID == rule.ToolID && existing.Risk == rule.Risk && existing.Origin == rule.Origin &&
			existing.SourceRuleID == rule.SourceRuleID && slices.Equal(existing.Effects, rule.Effects) && bytes.Equal(existing.Scope, rule.Scope) {
			return false, nil
		}
		return false, ErrScopedRuleExists
	}
	if state.Revision == ^uint64(0) {
		return false, fmt.Errorf("session: security revision exhausted")
	}
	rule = cloneScopedRule(rule)
	rule.CreatedAt = time.Now()
	rec := newSecurityRuleRecord(state.Revision+1, "grant", rule, rule.CreatedAt)
	if err := s.appendRecord(rec); err != nil {
		return false, fmt.Errorf("session: persist scoped rule %s: %w", rule.ID, err)
	}
	s.recs = append(s.recs, rec)
	return true, nil
}

// RevokeScopedRule appends a tombstone for an active session-only authorization.
func (s *Store) RevokeScopedRule(id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("session: scoped rule id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return ErrSessionArchived
	}
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.appendPoisoned {
		return ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return ErrSecurityStateInvalid
	}

	found := false
	for _, existing := range state.Rules {
		if existing.ID == id {
			found = true
			break
		}
	}
	if !found {
		return ErrScopedRuleMissing
	}
	if state.Revision == ^uint64(0) {
		return fmt.Errorf("session: security revision exhausted")
	}
	rec := newSecurityRuleRecord(state.Revision+1, "revoke", ScopedRule{ID: id}, time.Now())
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: revoke scoped rule %s: %w", id, err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// RevokeScopedRuleAtRevision appends a revoke only if expectedRevision is current.
func (s *Store) RevokeScopedRuleAtRevision(id string, expectedRevision uint64) error {
	if strings.TrimSpace(id) == "" || id != strings.TrimSpace(id) {
		return fmt.Errorf("session: scoped rule id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return ErrSessionArchived
	}
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.appendPoisoned {
		return ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return ErrSecurityStateInvalid
	}
	if state.Revision != expectedRevision {
		return ErrSecurityRevisionConflict
	}
	found := false
	for _, existing := range state.Rules {
		if existing.ID == id {
			found = true
			break
		}
	}
	if !found {
		return ErrScopedRuleMissing
	}
	if state.Revision == ^uint64(0) {
		return fmt.Errorf("session: security revision exhausted")
	}
	rec := newSecurityRuleRecord(state.Revision+1, "revoke", ScopedRule{ID: id}, time.Now())
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: revoke scoped rule %s: %w", id, err)
	}
	s.recs = append(s.recs, rec)
	return nil
}

// SecurityState returns a defensive copy of the latest valid session security state.
// Missing or invalid records leave the approval mode at Manual and never grant access.
func (s *Store) SecurityState() SecurityState {
	state, _ := s.SecurityStateChecked()
	return state
}

// SecurityStateChecked reports corrupt or poisoned state without exposing any grants.
func (s *Store) SecurityStateChecked() (SecurityState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendPoisoned {
		return SecurityState{ApprovalMode: ApprovalModeManual}, ErrStorePoisoned
	}
	state, valid := replaySecurityState(s.recs)
	if !valid {
		return state, ErrSecurityStateInvalid
	}
	return state, nil
}

func validApprovalMode(mode ApprovalMode) bool {
	return mode == ApprovalModeManual || mode == ApprovalModeAcceptEdits || mode == ApprovalModeAuto
}

func validateScopedRule(rule ScopedRule) error {
	if strings.TrimSpace(rule.ID) == "" || rule.ID != strings.TrimSpace(rule.ID) || len(rule.ID) > 256 {
		return fmt.Errorf("session: scoped rule id is required and must be at most 256 bytes")
	}
	if strings.TrimSpace(rule.ToolID) == "" || rule.ToolID != strings.TrimSpace(rule.ToolID) || len(rule.ToolID) > 256 {
		return fmt.Errorf("session: scoped rule tool id is required and must be at most 256 bytes")
	}
	if strings.TrimSpace(rule.Risk) == "" || rule.Risk != strings.TrimSpace(rule.Risk) || len(rule.Risk) > 64 {
		return fmt.Errorf("session: scoped rule risk is required and must be at most 64 bytes")
	}
	if len(rule.Scope) == 0 || len(rule.Scope) > 64*1024 {
		return fmt.Errorf("session: scoped rule scope must be a JSON object under 64 KiB")
	}
	var scope map[string]json.RawMessage
	if err := json.Unmarshal(rule.Scope, &scope); err != nil || scope == nil {
		return fmt.Errorf("session: scoped rule scope must be a JSON object")
	}
	if len(rule.Effects) > 64 {
		return fmt.Errorf("session: scoped rule has too many effects")
	}
	for _, effect := range rule.Effects {
		if strings.TrimSpace(effect) == "" || len(effect) > 128 {
			return fmt.Errorf("session: scoped rule effect must be non-empty and at most 128 bytes")
		}
	}
	switch rule.Origin {
	case "", ScopedRuleOriginManual:
		if rule.SourceRuleID != "" {
			return fmt.Errorf("session: manual scoped rule cannot reference a source rule")
		}
	case ScopedRuleOriginLegacyImport:
		if strings.TrimSpace(rule.SourceRuleID) == "" || rule.SourceRuleID != strings.TrimSpace(rule.SourceRuleID) || len(rule.SourceRuleID) > 256 {
			return fmt.Errorf("session: imported scoped rule requires a valid source rule id")
		}
	default:
		return fmt.Errorf("session: invalid scoped rule origin %q", rule.Origin)
	}
	return nil
}

func replaySecurityState(recs []Record) (SecurityState, bool) {
	state := SecurityState{ApprovalMode: ApprovalModeManual}
	rules := make(map[string]ScopedRule)
	for _, rec := range recs {
		switch rec.Kind {
		case kindSecurityInvalid:
			return SecurityState{ApprovalMode: ApprovalModeManual}, false
		case kindSecurityState:
			if rec.Security == nil || rec.Security.Version != 1 || !validApprovalMode(rec.Security.ApprovalMode) ||
				rec.Security.Revision <= state.Revision || rec.Security.CreatedAt.IsZero() {
				return SecurityState{ApprovalMode: ApprovalModeManual}, false
			}
			state.ApprovalMode = rec.Security.ApprovalMode
			state.Revision = rec.Security.Revision
		case kindSecurityRule:
			if rec.Rule == nil || rec.Rule.Version != 1 || rec.Rule.Revision <= state.Revision || rec.Rule.CreatedAt.IsZero() {
				return SecurityState{ApprovalMode: ApprovalModeManual}, false
			}
			switch rec.Rule.Action {
			case "grant":
				rule := ScopedRule{
					ID: rec.Rule.RuleID, ToolID: rec.Rule.ToolID,
					Scope: append(json.RawMessage(nil), rec.Rule.Scope...),
					Risk:  rec.Rule.Risk, Effects: append([]string(nil), rec.Rule.Effects...),
					Origin: rec.Rule.Origin, SourceRuleID: rec.Rule.SourceRuleID,
					CreatedAt: rec.Rule.CreatedAt,
				}
				if validateScopedRule(rule) != nil {
					return SecurityState{ApprovalMode: ApprovalModeManual}, false
				}
				if _, exists := rules[rule.ID]; exists {
					return SecurityState{ApprovalMode: ApprovalModeManual}, false
				}
				rules[rule.ID] = rule
			case "revoke":
				if rec.Rule.RuleID == "" || rec.Rule.RuleID != strings.TrimSpace(rec.Rule.RuleID) ||
					rec.Rule.ToolID != "" || len(rec.Rule.Scope) != 0 || rec.Rule.Risk != "" || len(rec.Rule.Effects) != 0 {
					return SecurityState{ApprovalMode: ApprovalModeManual}, false
				}
				if _, ok := rules[rec.Rule.RuleID]; !ok {
					return SecurityState{ApprovalMode: ApprovalModeManual}, false
				}
				delete(rules, rec.Rule.RuleID)
			default:
				return SecurityState{ApprovalMode: ApprovalModeManual}, false
			}
			state.Revision = rec.Rule.Revision
		}
	}
	state.Rules = make([]ScopedRule, 0, len(rules))
	for _, rule := range rules {
		state.Rules = append(state.Rules, cloneScopedRule(rule))
	}
	slices.SortFunc(state.Rules, func(a, b ScopedRule) int { return strings.Compare(a.ID, b.ID) })
	return state, true
}

func cloneScopedRule(rule ScopedRule) ScopedRule {
	rule.Scope = append(json.RawMessage(nil), rule.Scope...)
	rule.Effects = append([]string(nil), rule.Effects...)
	return rule
}

// Title 返回最后一条 title 记录，没有则零值。
func (s *Store) Title() TitleState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return titleFromRecords(s.recs)
}

// AppendTitle 原样追加一条标题记录。归档会话只读，拒绝任何标题写入。
// TitleSnapshot returns the latest title and the first recorded user message.
func (s *Store) TitleSnapshot() (TitleState, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.recs {
		if rec.Kind == kindMsg && rec.Msg != nil && rec.Msg.Role == "user" {
			return titleFromRecords(s.recs), rec.Msg.Content
		}
	}
	return titleFromRecords(s.recs), ""
}

func (s *Store) AppendTitle(title string) (TitleState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return TitleState{}, fmt.Errorf("session: cannot title archived session")
	}
	if s.titleVersion == ^uint64(0) {
		return TitleState{}, fmt.Errorf("session: title version exhausted")
	}
	// A failed sync may still leave the record on disk; never reuse its version in this Store.
	s.titleVersion++
	rec := newTitleRecord(title, time.Now())
	rec.Title.Version = s.titleVersion
	if err := s.appendRecord(rec); err != nil {
		return TitleState{}, fmt.Errorf("session: append title: %w", err)
	}
	s.recs = append(s.recs, rec)
	return *rec.Title, nil
}

// ── 内部辅助 ──────────────────────────────────────────────────────────

// buildActiveView 从记录集与 head 构建活跃视图：沿 parent 链回溯到根（带 visited
// 防环），反转得正向顺序，compact 节点转为 system 摘要消息（链穿过它继续回溯，
// compact 只替换覆盖段、不截断更早历史）。Store.ActiveView / activeViewLocked 与
// 归档只读视图（ArchiveView.ActiveView）共用同一实现，语义天然一致。
func buildActiveView(recs []Record, head string) []core.Message {
	if head == "" {
		return nil
	}
	byID := make(map[string]Record, len(recs))
	for _, r := range recs {
		if r.Kind == kindMsg || r.Kind == kindCompact {
			byID[r.NodeID()] = r
		}
	}
	var chain []Record
	cur := head
	visited := make(map[string]bool) // 防循环
	for cur != "" && !visited[cur] {
		visited[cur] = true
		r, ok := byID[cur]
		if !ok {
			slog.Warn("session: head points to unknown node", "head", head, "missing", cur)
			break
		}
		chain = append(chain, r)
		cur = r.ParentID()
	}
	slices.Reverse(chain)
	var msgs []core.Message
	for _, r := range chain {
		msgs = append(msgs, recordToMessage(r))
	}
	return msgs
}

// checkpointsFromRecords 从记录集提取检查点摘要，按记录追加顺序倒序（最新在前）。
// limit > 0 时最多返回最近 limit 个；limit <= 0 返回全部。
// Store.Checkpoints 与 ArchiveView.Checkpoints 共用。
func checkpointsFromRecords(recs []Record, limit int) []Checkpoint {
	cks := make([]Checkpoint, 0, 8)
	for i := len(recs) - 1; i >= 0; i-- {
		if limit > 0 && len(cks) >= limit {
			break
		}
		r := recs[i]
		if r.Kind == kindCheckpoint && r.CK != nil {
			cks = append(cks, Checkpoint{
				ID:        r.CK.ID,
				At:        r.CK.At,
				Preview:   r.CK.Preview,
				CreatedAt: r.CK.CreatedAt,
			})
		}
	}
	return cks
}

// metadataFromRecords returns the first valid metadata record. Metadata is
// immutable, so later records are ignored rather than silently changing identity.
func metadataFromRecords(recs []Record) (Metadata, bool) {
	for _, r := range recs {
		if r.Kind == kindMetadata && r.Meta != nil && r.Meta.SessionID != "" {
			return Metadata{SessionID: r.Meta.SessionID, CreatedAt: r.Meta.CreatedAt, UpdatedAt: metadataUpdatedAt(r.Meta), Values: cloneStringMap(r.Meta.Values)}, true
		}
	}
	return Metadata{}, false
}

func metadataUpdatedAt(metadata *metadataFields) time.Time {
	if metadata != nil && metadata.UpdatedAt != nil && !metadata.UpdatedAt.IsZero() {
		return *metadata.UpdatedAt
	}
	if metadata == nil {
		return time.Time{}
	}
	return metadata.CreatedAt
}

// workspaceFromRecords 返回最后一条 workspace 记录声明的路径（last-wins，
// 无声明返回空串）。Store.Workspace 与 ArchiveView.Workspace 共用，
// 语义天然一致。
func workspaceFromRecords(recs []Record) string {
	for i := len(recs) - 1; i >= 0; i-- {
		if r := recs[i]; r.Kind == kindWorkspace && r.Ws != nil {
			return r.Ws.Path
		}
	}
	return ""
}

// archivedFromRecords 报告记录集中是否存在 archived 记录。Store.Archived 与
// ArchiveView.Archived 共用。
func archivedFromRecords(recs []Record) bool {
	for _, r := range recs {
		if r.Kind == kindArchived && r.Arc != nil {
			return true
		}
	}
	return false
}

func titleFromRecords(recs []Record) TitleState {
	for i := len(recs) - 1; i >= 0; i-- {
		if r := recs[i]; r.Kind == kindTitle && r.Title != nil {
			return *r.Title
		}
	}
	return TitleState{}
}

func firstNodeID(recs []Record) string {
	for _, r := range recs {
		if (r.Kind == kindMsg || r.Kind == kindCompact) && r.NodeID() != "" {
			return r.NodeID()
		}
	}
	return ""
}

func timeFromRecords(recs []Record) time.Time {
	for _, r := range recs {
		if created := r.Created(); !created.IsZero() {
			return created
		}
	}
	return time.Time{}
}

func restrictArchivePermissions(dir string) error {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("session: read archive dir: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("session: restrict archive dir: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if err := os.Chmod(filepath.Join(dir, entry.Name()), 0o600); err != nil {
			return fmt.Errorf("session: restrict archive file %s: %w", entry.Name(), err)
		}
	}
	return nil
}

// appendRecord 将一条记录序列化后追加到文件末尾并 fsync。
// 调用方必须持有 s.mu。
func (s *Store) appendRecord(r Record) error {
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.appendPoisoned {
		return ErrStorePoisoned
	}
	if s.appendBlocked {
		return ErrSecurityStateInvalid
	}
	data, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("marshal record: %w", err)
	}
	data = append(data, '\n')
	offset, err := s.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("locate append offset: %w", err)
	}
	n, writeErr := s.file.Write(data)
	if writeErr != nil {
		return s.rollbackFailedAppend(offset, fmt.Errorf("write record: %w", writeErr))
	}
	if n != len(data) {
		return s.rollbackFailedAppend(offset, fmt.Errorf("write record: %w", io.ErrShortWrite))
	}

	var syncErr error
	if s.syncAppend != nil {
		syncErr = s.syncAppend()
	} else {
		syncErr = s.file.Sync()
	}
	if syncErr != nil {
		return s.rollbackFailedAppend(offset, fmt.Errorf("sync after write: %w", syncErr))
	}
	return nil
}

func (s *Store) rollbackFailedAppend(offset int64, appendErr error) error {
	if err := s.file.Truncate(offset); err != nil {
		return s.poisonAfterFailedRollback(appendErr, fmt.Errorf("truncate failed: %w", err))
	}
	if err := s.file.Sync(); err != nil {
		return s.poisonAfterFailedRollback(appendErr, fmt.Errorf("sync rollback failed: %w", err))
	}
	return appendErr
}

func (s *Store) poisonAfterFailedRollback(appendErr, rollbackErr error) error {
	s.appendPoisoned = true
	markerErr := persistSecurityPoisonMarker(s.dir)
	if markerErr != nil {
		return fmt.Errorf("%w: append failed: %v; rollback failed: %v; persist fail-closed marker failed: %v", ErrStorePoisoned, appendErr, rollbackErr, markerErr)
	}
	return fmt.Errorf("%w: append failed: %v; rollback failed: %v", ErrStorePoisoned, appendErr, rollbackErr)
}

func securityAppendPoisoned(dir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, securityPoisonMarker))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func persistSecurityPoisonMarker(dir string) error {
	path := filepath.Join(dir, securityPoisonMarker)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return syncDirectory(dir)
	}
	if err != nil {
		return err
	}
	if syncErr := file.Sync(); syncErr != nil {
		_ = file.Close()
		return syncErr
	}
	if err := file.Close(); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

// hasID 检查 id 是否已存在于记录的 msg/compact 节点中。
func (s *Store) hasID(id string) bool {
	for _, r := range s.recs {
		if (r.Kind == kindMsg || r.Kind == kindCompact) && r.NodeID() == id {
			return true
		}
	}
	return false
}

// activePathIDs 返回当前活跃路径上所有 msg/compact 节点的 id 顺序列表。
func (s *Store) activePathIDs() (ids []string, parentOf map[string]string) {
	// 先构建 id → record 索引
	byID := make(map[string]Record, len(s.recs))
	for _, r := range s.recs {
		if r.Kind == kindMsg || r.Kind == kindCompact {
			byID[r.NodeID()] = r
		}
	}

	parentOf = make(map[string]string)
	var chain []string
	cur := s.head
	visited := make(map[string]bool)
	for cur != "" && !visited[cur] {
		visited[cur] = true
		r, ok := byID[cur]
		if !ok {
			break
		}
		chain = append(chain, cur)
		parentOf[cur] = r.ParentID()
		cur = r.ParentID()
	}
	slices.Reverse(chain)
	return chain, parentOf
}

// activeViewLocked 同 ActiveView 但不加锁（调用方持锁）。
func (s *Store) activeViewLocked() []core.Message {
	return buildActiveView(s.recs, s.head)
}

// remapCursor 在 compact 时映射游标：保留段原消息 → 对应副本。
// retainIDs: 保留段原消息 id 序列
// cloneMap: 原 id → 克隆 id
// lastClone: 最后一个副本 id（保留段末尾节点的副本，copyOf 的最后一条克隆）
func (s *Store) remapCursor(retainIDs []string, cloneMap map[string]string, lastClone string, _ []string) {
	if s.cursor == "" {
		return
	}

	// 游标在保留段中 → 指向对应副本
	for _, origID := range retainIDs {
		if s.cursor == origID {
			if cloneID, ok := cloneMap[origID]; ok {
				s.cursor = cloneID
			}
			return
		}
	}

	// 游标在保留段末尾之后（即 head 位置或更后）→ 指向最后副本
	// 判定：游标不在保留段里，且在活跃路径上处于保留段之后的位置
	if s.cursor == s.head {
		s.cursor = lastClone
		return
	}

	// 游标在覆盖段或更早 → 不动（落路径外，PendingAfterCursor 兜底全量）
}

// ── 文件操作 ──────────────────────────────────────────────────────────

// legacyDataFileName 是 v1 数据文件名。会话形态目录改用 v2 名
// <basename>.jsonl，本名保留两处身份：存量数据的兼容读路径（一次性布局迁移前
// 不重命名）与非会话形态目录（测试目录、legacy 根槽）的恒定文件名。
const legacyDataFileName = "current.jsonl"

// sessionShapedBasename accepts only generated session_<lower-hex> and legacy_<lower-hex>
// IDs. Strict matching limits v2 filenames to real sessions; test/config directories and
// the legacy root slot continue using current.jsonl and cannot collide with v2 resolution.
func sessionShapedBasename(name string) bool {
	for _, prefix := range []string{"session_", "legacy_"} {
		if strings.HasPrefix(name, prefix) && isLowerHex(name[len(prefix):]) {
			return true
		}
	}
	return false
}

// isLowerHex 报告 s 是否为非空的全小写十六进制串（sessionShapedBasename 的
// 后缀校验）。
func isLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// newDataFileName 返回「新建」场景的数据文件名（无存量探测）：会话形态目录用
// v2 名 <basename>.jsonl，否则维持 current.jsonl。
// resolveDataFilePath 在两个候选都不存在时回落到同一结果（新建路径一致）。
func newDataFileName(dir string) string {
	if sessionShapedBasename(filepath.Base(dir)) {
		return filepath.Base(dir) + ".jsonl"
	}
	return legacyDataFileName
}

// resolveDataFilePath prefers <basename>.jsonl for session-shaped directories, falls back
// to current.jsonl for legacy data, and chooses the v2 name when neither exists. Legacy
// files are read without renaming; non-session directories always use current.jsonl.
// Store and Repository share this resolver to keep read/write path selection consistent.
func resolveDataFilePath(dir string) string {
	current := filepath.Join(dir, legacyDataFileName)
	if !sessionShapedBasename(filepath.Base(dir)) {
		return current
	}
	v2 := filepath.Join(dir, filepath.Base(dir)+".jsonl")
	if _, err := os.Stat(v2); err == nil {
		return v2
	}
	if _, err := os.Stat(current); err == nil {
		return current
	}
	return v2
}

// loadRecords skips malformed JSONL rows during conversation replay, but adds an internal
// sentinel so security replay fails closed. Open preserves malformed tails when security
// history precedes them; otherwise it retains the legacy partial-tail repair behavior.
func loadRecords(path string) (recs []Record, lastGoodEnd int64, err error) {
	lastGoodEnd, err = scanJSONL(path, func(line []byte, lineEnd int64) bool {
		var r Record
		if uerr := json.Unmarshal(line, &r); uerr != nil {
			slog.Warn("session: skip malformed jsonl row and fail closed on security replay", "err", uerr, "line_preview", truncate(string(line), 80))
			recs = append(recs, Record{Kind: kindSecurityInvalid})
			return false
		}
		recs = append(recs, r)
		return true
	})
	if err != nil {
		return nil, 0, err
	}
	return recs, lastGoodEnd, nil
}

// scanJSONL is the shared JSONL scanner for session and run journals. It skips empty
// lines; oversized or invalid rows are rejected by handle. It returns the last accepted
// row's ending offset, clamps a valid unterminated final line to file size, and returns
// scan errors explicitly with a zero offset.
func scanJSONL(path string, handle func(line []byte, lineEnd int64) bool) (int64, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()

	var pos int64 // 已扫描过的字节偏移（行内容 + 行尾分隔符）
	var lastGoodEnd int64
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		// Scanner 消费行内容与行尾 '\n'；文件末行无 '\n' 时下面的 +1 会把
		// lineEnd 报到 size+1，循环后统一钳回文件大小（该行内容合法即无截断
		// 需求，钳回后恰为行末）。
		lineEnd := pos + int64(len(sc.Bytes())) + 1
		pos = lineEnd
		if len(line) == 0 {
			continue
		}
		if handle(line, lineEnd) {
			lastGoodEnd = lineEnd
		}
	}
	if err := sc.Err(); err != nil {
		return 0, fmt.Errorf("scan %s: %w", path, err)
	}
	if info, statErr := f.Stat(); statErr == nil && lastGoodEnd > info.Size() {
		lastGoodEnd = info.Size()
	}
	return lastGoodEnd, nil
}

// truncate 按 rune 截断字符串到 max 长度，中文安全。max <= 0 不截断（防 slice 越界 panic）。
func truncate(s string, max int) string {
	runes := []rune(s)
	if max <= 0 || len(runes) <= max {
		return s
	}
	return string(runes[:max]) + "…"
}

// ── detectCompact 纯函数 ──────────────────────────────────────────────

// DetectCompact detects compression when the new conversation is shorter and starts with
// a system summary. It returns the contiguous old-view prefix ending before the first
// surviving message; if no messages overlap, it covers the entire old view when IDs exist.
func DetectCompact(oldView, newConv []core.Message) (from, to, summary string, ok bool) {
	if len(newConv) >= len(oldView) || len(newConv) == 0 {
		return "", "", "", false
	}
	if newConv[0].Role != "system" {
		return "", "", "", false
	}
	summary = newConv[0].Content

	// 构建 newConv 的 id 集合
	newIDs := make(map[string]bool, len(newConv))
	for _, m := range newConv {
		if m.MsgID != "" {
			newIDs[m.MsgID] = true
		}
	}

	// 找 oldView 中第一个仍在 newConv 里的消息位置
	splitIdx := -1
	for i, m := range oldView {
		if m.MsgID != "" && newIDs[m.MsgID] {
			splitIdx = i
			break
		}
	}

	if splitIdx < 0 {
		// 没有任何消息重叠 → 尝试覆盖全部
		if len(oldView) > 0 && oldView[0].MsgID != "" && oldView[len(oldView)-1].MsgID != "" {
			return oldView[0].MsgID, oldView[len(oldView)-1].MsgID, summary, true
		}
		return "", "", "", false
	}

	if splitIdx == 0 {
		// 第一条就重叠了，没有覆盖段
		return "", "", "", false
	}

	// covered = oldView[:splitIdx]，必须是连续前缀
	covered := oldView[:splitIdx]
	if len(covered) == 0 {
		return "", "", "", false
	}

	// 验证 covered 段消息都有 id
	if covered[0].MsgID == "" || covered[len(covered)-1].MsgID == "" {
		return "", "", "", false
	}

	return covered[0].MsgID, covered[len(covered)-1].MsgID, summary, true
}
