package task

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// ExecutionStore 以 JSONL 追加快照持久化 Execution：每行一条完整快照，重放时同 ID
// 后行覆盖前行；半行写入（崩溃残留）静默跳过。path 为空时是纯内存 store（测试/嵌入式用）。
type ExecutionStore struct {
	mu    sync.Mutex
	path  string
	file  *os.File
	items map[string]*Execution
	order []string
}

// OpenExecutions 打开（或创建）execution store 并重放已有记录。
func OpenExecutions(path string) (*ExecutionStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("execution: mkdir: %w", err)
	}
	if err := trimExecutionPartialLine(path); err != nil {
		return nil, fmt.Errorf("execution: recover tail: %w", err)
	}
	s := &ExecutionStore{
		path:  path,
		items: make(map[string]*Execution),
	}
	if err := s.replay(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("execution: open %s: %w", path, err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("restrict %s: %w", path, err)
	}
	s.file = f
	return s, nil
}

// NewMemoryExecutionStore 返回不落盘的内存 execution store。
func NewMemoryExecutionStore() *ExecutionStore {
	return &ExecutionStore{items: make(map[string]*Execution)}
}

func trimExecutionPartialLine(path string) error {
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

func (s *ExecutionStore) replay() error {
	f, err := os.Open(s.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("execution: open %s: %w", s.path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var exec Execution
		if err := json.Unmarshal(line, &exec); err != nil || exec.ID == "" {
			continue
		}
		if _, ok := s.items[exec.ID]; !ok {
			s.order = append(s.order, exec.ID)
		}
		clone := exec
		s.items[exec.ID] = &clone
	}
	return scanner.Err()
}

func (s *ExecutionStore) appendLocked(e *Execution) error {
	if s.file != nil {
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("execution: marshal: %w", err)
		}
		if _, err := s.file.Write(append(data, '\n')); err != nil {
			return fmt.Errorf("execution: append: %w", err)
		}
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("execution: sync: %w", err)
		}
	}
	clone := *e
	if _, exists := s.items[e.ID]; !exists {
		s.order = append(s.order, e.ID)
	}
	s.items[e.ID] = &clone
	return nil
}

// Add 写入新的 Execution；ID 冲突、空 TaskID 或非 created 状态报错。
func (s *ExecutionStore) Add(e *Execution) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.ID == "" {
		return fmt.Errorf("execution: empty id")
	}
	if e.TaskID == "" {
		return fmt.Errorf("execution: task id is required")
	}
	if _, ok := s.items[e.ID]; ok {
		return fmt.Errorf("execution: duplicate id %s", e.ID)
	}
	if e.Status != ExecutionCreated {
		return fmt.Errorf("execution: new execution must be %s, got %s", ExecutionCreated, e.Status)
	}
	if e.Version == 0 {
		e.Version = 1
	}
	return s.appendLocked(e)
}

// Save 追加 Execution 快照：必须已存在，且版本恰好前进 1（防并发覆盖）。
func (s *ExecutionStore) Save(e *Execution) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.items[e.ID]
	if !ok {
		return fmt.Errorf("execution: unknown id %s", e.ID)
	}
	if e.Version != stored.Version+1 {
		return fmt.Errorf("%w: execution %s version %d (stored %d)", ErrExecutionVersionConflict, e.ID, e.Version, stored.Version)
	}
	return s.appendLocked(e)
}

// ErrExecutionVersionConflict 并发更新覆盖保护。
var ErrExecutionVersionConflict = fmt.Errorf("execution: version conflict")

// Get 返回 Execution 副本。
func (s *ExecutionStore) Get(id string) (Execution, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[id]
	if !ok {
		return Execution{}, false
	}
	return *e, true
}

// FindByTask 按 Sequence 升序返回某任务的全部 Execution 副本。
func (s *ExecutionStore) FindByTask(taskID string) []Execution {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Execution
	for _, id := range s.order {
		if e := s.items[id]; e.TaskID == taskID {
			out = append(out, *e)
		}
	}
	// 追加快照里同 ID 不重排，order 是首次出现顺序；按 sequence 排序保证稳定。
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j-1].Sequence > out[j].Sequence; j-- {
			out[j-1], out[j] = out[j], out[j-1]
		}
	}
	return out
}

// List 按首次写入顺序返回全部 Execution 副本。
func (s *ExecutionStore) List() []Execution {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Execution, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, *s.items[id])
	}
	return out
}

// Close 落盘关闭。
func (s *ExecutionStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	return s.file.Close()
}
