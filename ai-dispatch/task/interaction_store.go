package task

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// InteractionStore 独立持久化 Interaction（JSONL 追加快照，重放同 ID 后行覆盖）。
// path 为空时是纯内存 store。
type InteractionStore struct {
	mu    sync.Mutex
	path  string
	file  *os.File
	items map[string]*Interaction
	order []string
}

// OpenInteractions 打开（或创建）interaction store 并重放已有记录。
func OpenInteractions(path string) (*InteractionStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("interaction: mkdir: %w", err)
	}
	if err := trimInteractionPartialLine(path); err != nil {
		return nil, fmt.Errorf("interaction: recover tail: %w", err)
	}
	s := &InteractionStore{path: path, items: make(map[string]*Interaction)}
	if err := s.replay(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("interaction: open %s: %w", path, err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("restrict %s: %w", path, err)
	}
	s.file = f
	return s, nil
}

// NewMemoryInteractionStore 返回不落盘的内存 interaction store。
func NewMemoryInteractionStore() *InteractionStore {
	return &InteractionStore{items: make(map[string]*Interaction)}
}

func trimInteractionPartialLine(path string) error {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read tail %s: %w", path, err)
	}
	if len(data) == 0 || data[len(data)-1] == '\n' {
		return nil
	}
	lastNewline := bytes.LastIndexByte(data, '\n')
	if err := os.Truncate(path, int64(lastNewline+1)); err != nil {
		return fmt.Errorf("trim partial record: %w", err)
	}
	return nil
}

func (s *InteractionStore) replay() error {
	f, err := os.Open(s.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("interaction: open %s: %w", s.path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var item Interaction
		if err := json.Unmarshal(line, &item); err != nil || item.ID == "" {
			continue
		}
		if _, ok := s.items[item.ID]; !ok {
			s.order = append(s.order, item.ID)
		}
		clone := item.Clone()
		s.items[item.ID] = &clone
	}
	return scanner.Err()
}

func (s *InteractionStore) appendLocked(i *Interaction) error {
	if s.file != nil {
		data, err := json.Marshal(i)
		if err != nil {
			return fmt.Errorf("interaction: marshal: %w", err)
		}
		if _, err := s.file.Write(append(data, '\n')); err != nil {
			return fmt.Errorf("interaction: append: %w", err)
		}
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("interaction: sync: %w", err)
		}
	}
	clone := i.Clone()
	if _, exists := s.items[i.ID]; !exists {
		s.order = append(s.order, i.ID)
	}
	s.items[i.ID] = &clone
	return nil
}

// Create 持久化新的 PENDING 交互请求，并实施单阻塞交互保守规则。
func (s *InteractionStore) Create(i *Interaction) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i.ID == "" {
		return fmt.Errorf("interaction: empty id")
	}
	if i.TaskID == "" || i.ExecutionID == "" {
		return fmt.Errorf("interaction: task id and execution id are required")
	}
	if !ValidInteractionType(i.Type) {
		return fmt.Errorf("interaction: invalid type %q", i.Type)
	}
	if i.Status != InteractionPending {
		return fmt.Errorf("interaction: new interaction must be %s, got %s", InteractionPending, i.Status)
	}
	if _, ok := s.items[i.ID]; ok {
		return fmt.Errorf("interaction: duplicate id %s", i.ID)
	}
	var pending []Interaction
	for _, id := range s.order {
		if item := s.items[id]; item.ExecutionID == i.ExecutionID && item.Status == InteractionPending {
			pending = append(pending, *item)
		}
	}
	pending = append(pending, *i)
	if err := VerifySinglePendingInteraction(pending); err != nil {
		return err
	}
	if i.Version == 0 {
		i.Version = 1
	}
	if i.CreatedAt.IsZero() {
		i.CreatedAt = time.Now()
	}
	return s.appendLocked(i)
}

// Save 追加交互快照：必须已存在且版本恰好前进 1。
func (s *InteractionStore) Save(i *Interaction) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.items[i.ID]
	if !ok {
		return fmt.Errorf("interaction: unknown id %s", i.ID)
	}
	if i.Version != stored.Version+1 {
		return fmt.Errorf("%w: interaction %s version %d (stored %d)", ErrInteractionVersionConflict, i.ID, i.Version, stored.Version)
	}
	return s.appendLocked(i)
}

// Settle 原子处理一条交互：只允许一个调用成功；同 requestID 的重复提交幂等返回。
func (s *InteractionStore) Settle(id string, target InteractionStatus, response json.RawMessage, requestID string) (Interaction, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.items[id]
	if !ok {
		return Interaction{}, false, fmt.Errorf("interaction: unknown id %s", id)
	}
	next := stored.Clone()
	settled, err := next.Settle(target, response, requestID)
	if err != nil {
		return Interaction{}, false, err
	}
	if !settled {
		return stored.Clone(), false, nil
	}
	if err := s.appendLocked(&next); err != nil {
		return Interaction{}, false, err
	}
	return next.Clone(), true, nil
}

// Get 返回交互副本。
func (s *InteractionStore) Get(id string) (Interaction, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[id]
	if !ok {
		return Interaction{}, false
	}
	return item.Clone(), true
}

// List 返回全部交互副本。
func (s *InteractionStore) List() []Interaction {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Interaction, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.items[id].Clone())
	}
	return out
}

// FindPendingByTask 返回某任务的 PENDING 交互。
func (s *InteractionStore) FindPendingByTask(taskID string) []Interaction {
	return s.find(func(i Interaction) bool { return i.TaskID == taskID && i.Status == InteractionPending })
}

// FindPendingByExecution 返回某 Execution 的 PENDING 交互。
func (s *InteractionStore) FindPendingByExecution(executionID string) []Interaction {
	return s.find(func(i Interaction) bool { return i.ExecutionID == executionID && i.Status == InteractionPending })
}

// FindByTask 返回某任务的全部交互。
func (s *InteractionStore) FindByTask(taskID string) []Interaction {
	return s.find(func(i Interaction) bool { return i.TaskID == taskID })
}

func (s *InteractionStore) find(pred func(Interaction) bool) []Interaction {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Interaction
	for _, id := range s.order {
		item := s.items[id]
		if pred(*item) {
			out = append(out, item.Clone())
		}
	}
	return out
}

// CancelPendingForExecution 在 Execution 结束时取消其未完成的交互。
func (s *InteractionStore) CancelPendingForExecution(executionID, requestID string) ([]Interaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cancelled []Interaction
	for _, id := range s.order {
		item := s.items[id]
		if item.ExecutionID != executionID || item.Status != InteractionPending {
			continue
		}
		next := item.Clone()
		settled, err := next.Settle(InteractionCancelled, nil, requestID)
		if err != nil {
			return cancelled, err
		}
		if settled {
			if err := s.appendLocked(&next); err != nil {
				return cancelled, err
			}
			cancelled = append(cancelled, next.Clone())
		}
	}
	return cancelled, nil
}

// Close 落盘关闭。
func (s *InteractionStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	return s.file.Close()
}
