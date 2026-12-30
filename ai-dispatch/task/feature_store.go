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

// FeatureRepository 是 Feature 聚合的持久化接口（get / findByFingerprint / list / save）。
type FeatureRepository interface {
	Get(id string) (Feature, bool)
	FindByFingerprint(fingerprint string) (Feature, bool)
	List() []Feature
	Save(feature *Feature) error
}

var _ FeatureRepository = (*FeatureStore)(nil)

// FeatureStore 以 JSONL 追加快照持久化 feature：每行一条完整快照，重放时同 ID
// 后行覆盖前行；半行写入（崩溃残留）在重放时静默跳过。风格对齐 Store。
type FeatureStore struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	features map[string]*Feature
	order    []string
}

// OpenFeatures 打开（或创建）feature store 并重放已有记录。
func OpenFeatures(path string) (*FeatureStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("feature: mkdir: %w", err)
	}
	if err := trimFeaturePartialLine(path); err != nil {
		return nil, fmt.Errorf("feature: recover tail: %w", err)
	}
	s := &FeatureStore{
		path:     path,
		features: make(map[string]*Feature),
	}
	if err := s.replay(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("feature: open %s: %w", path, err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("restrict %s: %w", path, err)
	}
	s.file = f
	return s, nil
}

func trimFeaturePartialLine(path string) error {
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

func (s *FeatureStore) replay() error {
	f, err := os.Open(s.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("feature: open %s: %w", s.path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var feat Feature
		if err := json.Unmarshal(line, &feat); err != nil || feat.ID == "" {
			continue // 崩溃残留的半行
		}
		if _, ok := s.features[feat.ID]; !ok {
			s.order = append(s.order, feat.ID)
		}
		clone := feat.Clone()
		s.features[feat.ID] = &clone
	}
	return scanner.Err()
}

// Add 写入新 feature；ID 冲突报错。
func (s *FeatureStore) Add(f *Feature) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := f.Validate(); err != nil {
		return err
	}
	if _, ok := s.features[f.ID]; ok {
		return fmt.Errorf("feature: duplicate id %s", f.ID)
	}
	if err := s.appendLocked(f); err != nil {
		return err
	}
	return nil
}

// Update 追加 feature 快照；必须已存在。
func (s *FeatureStore) Update(f *Feature) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.features[f.ID]; !ok {
		return fmt.Errorf("feature: unknown id %s", f.ID)
	}
	clone := f.Clone()
	clone.UpdatedAt = clone.UpdatedAt.UTC()
	if err := s.appendLocked(&clone); err != nil {
		return err
	}
	return nil
}

func (s *FeatureStore) appendLocked(f *Feature) error {
	data, err := json.Marshal(f)
	if err != nil {
		return fmt.Errorf("feature: marshal: %w", err)
	}
	if _, err := s.file.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("feature: append: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("feature: sync: %w", err)
	}
	clone := f.Clone()
	if _, exists := s.features[f.ID]; !exists {
		s.order = append(s.order, f.ID)
	}
	s.features[f.ID] = &clone
	return nil
}

// Get 返回 feature 副本。
func (s *FeatureStore) Get(id string) (Feature, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.features[id]
	if !ok {
		return Feature{}, false
	}
	return f.Clone(), true
}

// List 按插入顺序返回全部 feature 副本。
func (s *FeatureStore) List() []Feature {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Feature, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.features[id].Clone())
	}
	return out
}

// FindByFingerprint 找同清单指纹的已有 feature（导入幂等）。
func (s *FeatureStore) FindByFingerprint(fp string) (Feature, bool) {
	if fp == "" {
		return Feature{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.order {
		if f := s.features[id]; f.Fingerprint == fp {
			return f.Clone(), true
		}
	}
	return Feature{}, false
}

// FindByRequestKey 找同请求键的已有 feature（改内容冲突检测）。
func (s *FeatureStore) FindByRequestKey(key string) (Feature, bool) {
	if key == "" {
		return Feature{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.order {
		if f := s.features[id]; f.RequestKey == key {
			return f.Clone(), true
		}
	}
	return Feature{}, false
}

// Save 追加 feature 快照：不存在则新建，存在则覆盖（同 ID 后行覆盖前行）。
func (s *FeatureStore) Save(f *Feature) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := f.Validate(); err != nil {
		return err
	}
	if _, ok := s.features[f.ID]; ok {
		clone := f.Clone()
		clone.UpdatedAt = time.Now().UTC()
		return s.appendLocked(&clone)
	}
	return s.appendLocked(f)
}

// Close 落盘关闭。
func (s *FeatureStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Close()
}
