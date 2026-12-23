package session

import (
	"fmt"
	"strings"
)

// Greeting returns a copy of the first greeting record. Historical sessions without
// a greeting return nil. Rewind/compaction never change this independent metadata.
func (s *Store) Greeting() *GreetingState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return greetingFromRecords(s.recs)
}

func greetingFromRecords(records []Record) *GreetingState {
	for _, rec := range records {
		if rec.Kind == kindGreeting && rec.Greeting != nil && strings.TrimSpace(rec.Greeting.Text) != "" {
			return cloneGreeting(rec.Greeting)
		}
	}
	return nil
}

func cloneGreeting(g *GreetingState) *GreetingState {
	copy := *g
	copy.Suggestions = append([]string{}, g.Suggestions...)
	return &copy
}

// AppendGreeting persists the initial greeting exactly once, independently of
// all messages, checkpoints, cursors and head records.
func (s *Store) AppendGreeting(g GreetingState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if archivedFromRecords(s.recs) {
		return fmt.Errorf("session: cannot greet archived session")
	}
	if greetingFromRecords(s.recs) != nil {
		return fmt.Errorf("session: greeting already exists")
	}
	if strings.TrimSpace(g.Text) == "" || g.GeneratedAt.IsZero() || g.Source == "" {
		return fmt.Errorf("session: invalid greeting")
	}
	rec := Record{Kind: kindGreeting, Greeting: cloneGreeting(&g)}
	if err := s.appendRecord(rec); err != nil {
		return fmt.Errorf("session: append greeting: %w", err)
	}
	s.recs = append(s.recs, rec)
	return nil
}
