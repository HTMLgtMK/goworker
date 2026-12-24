package scheduler

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
)

type snapshot struct {
	Version    int                  `json:"version"`
	Schedules  map[string]Schedule  `json:"schedules"`
	Executions map[string]Execution `json:"executions"`
}

func (s snapshot) clone() snapshot {
	return snapshot{s.Version, maps.Clone(s.Schedules), maps.Clone(s.Executions)}
}

// store holds an exclusive stable lock for the entire service lifetime, including recovery.
// All mutations publish one atomic snapshot under Service.mu.
type store struct {
	dir      string
	lock     *os.File
	poisoned bool
}

func openStore(dir string) (*store, snapshot, error) {
	empty := snapshot{1, map[string]Schedule{}, map[string]Execution{}}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, empty, err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, empty, err
	}
	lock, err := lockStore(dir)
	if err != nil {
		return nil, empty, err
	}
	s := &store{dir: dir, lock: lock}
	b, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return s, empty, nil
	}
	if err == nil {
		empty = snapshot{}
		err = json.Unmarshal(b, &empty)
	}
	if err == nil && (empty.Version != 1 || empty.Schedules == nil || empty.Executions == nil) {
		err = errors.New("scheduler: invalid store schema")
	}
	if err == nil {
		for k, v := range empty.Schedules {
			if k != v.ID || v.ID == "" || v.SessionID == "" || v.Revision == 0 {
				err = errors.New("scheduler: invalid persisted schedule")
				break
			}
		}
		for k, v := range empty.Executions {
			def, exists := empty.Schedules[v.ScheduleID]
			if !exists || def.SessionID != v.SessionID || v.ScheduleRevision == 0 || v.ScheduleRevision > def.Revision || v.ScheduledAt.IsZero() || v.Deadline.Before(v.ScheduledAt) || v.ID != occurrenceID(v.ScheduleID, v.ScheduledAt, v.ManualRequestID) || (!v.State.Terminal() && (v.Prompt == "" || v.TimeoutSeconds <= 0)) || k != v.ID || v.ID == "" || v.SessionID == "" || v.ScheduleID == "" ||
				(!v.State.Terminal() && v.State != Pending && v.State != Dispatching && v.State != Accepted) {
				err = errors.New("scheduler: invalid persisted execution")
				break
			}
		}
	}
	if err != nil {
		_ = s.close()
		return nil, snapshot{}, fmt.Errorf("scheduler: read store: %w", err)
	}
	return s, empty, nil
}

func (s *store) save(data snapshot) error {
	if s.poisoned {
		return errors.New("scheduler: store durability uncertain; restart required")
	}
	f, err := os.CreateTemp(s.dir, "state-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(data); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(s.dir, "state.json")); err != nil {
		return err
	}
	// After rename, a directory sync failure has ambiguous durability. Refuse
	// further writes/dispatch until reopened; never retry from stale memory.
	dir, err := os.Open(s.dir)
	if err == nil {
		err = errors.Join(dir.Sync(), dir.Close())
	}
	if err != nil {
		s.poisoned = true
	}
	return err
}
func (s *store) close() error { return s.lock.Close() }

func pruneDeleted(data *snapshot) {
	used := map[string]bool{}
	for _, e := range data.Executions {
		used[e.ScheduleID] = true
	}
	for k, v := range data.Schedules {
		if v.Deleted && !used[k] {
			delete(data.Schedules, k)
		}
	}
}
