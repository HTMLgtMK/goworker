package memory

import (
	"context"
	"fmt"
	"strings"
)

func (s *memoryService) ListConflicts(ctx context.Context, actor Actor, query ConflictQuery) ([]Conflict, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return nil, err
	}
	if query.Status == "" {
		query.Status = ConflictOpen
	}
	if query.Status != ConflictOpen && query.Status != ConflictResolved && query.Status != ConflictDismissed {
		return nil, fmt.Errorf("memory: unsupported conflict status: %w", ErrInvalid)
	}
	if query.Limit <= 0 {
		query.Limit = 50
	}
	if query.Limit > 200 {
		return nil, fmt.Errorf("memory: conflict page limit exceeds 200: %w", ErrInvalid)
	}
	store, ok := s.store.(ConflictStore)
	if !ok {
		return nil, ErrUnavailable
	}
	return store.ListConflicts(ctx, query)
}

func (s *memoryService) GetConflict(ctx context.Context, actor Actor, id string) (Conflict, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return Conflict{}, err
	}
	if id == "" {
		return Conflict{}, fmt.Errorf("memory: conflict ID is required: %w", ErrInvalid)
	}
	store, ok := s.store.(ConflictStore)
	if !ok {
		return Conflict{}, ErrUnavailable
	}
	return store.GetConflict(ctx, id)
}

func (s *memoryService) ResolveConflict(ctx context.Context, actor Actor, input ResolveConflictInput) (Conflict, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return Conflict{}, err
	}
	if input.ConflictID == "" || input.ExpectedConflictRevision == 0 {
		return Conflict{}, fmt.Errorf("memory: conflict ID and expected revision are required: %w", ErrInvalid)
	}
	switch input.Resolution {
	case ConflictKeepExisting, ConflictDismiss:
		if input.Input != nil {
			return Conflict{}, fmt.Errorf("memory: resolution does not accept an item value: %w", ErrInvalid)
		}
	case ConflictAcceptCandidate, ConflictMerge:
		if input.Input == nil {
			return Conflict{}, fmt.Errorf("memory: accepted conflict resolution requires an item value: %w", ErrInvalid)
		}
		normalized, err := normalizeManualInput(*input.Input)
		if err != nil {
			return Conflict{}, err
		}
		input.Input = &normalized
	default:
		return Conflict{}, fmt.Errorf("memory: unsupported conflict resolution: %w", ErrInvalid)
	}
	store, ok := s.store.(ConflictStore)
	if !ok {
		return Conflict{}, ErrUnavailable
	}
	return store.ResolveConflict(ctx, input)
}

func (s *memoryService) ListJobs(ctx context.Context, actor Actor, query JobQuery) ([]Job, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return nil, err
	}
	if query.Kind != "" && query.Kind != JobExtract && query.Kind != JobConsolidate && query.Kind != JobManualTrigger {
		return nil, fmt.Errorf("memory: unsupported job kind: %w", ErrInvalid)
	}
	if query.Status != "" && !validJobStatus(query.Status) {
		return nil, fmt.Errorf("memory: unsupported job status: %w", ErrInvalid)
	}
	if query.Limit <= 0 {
		query.Limit = 50
	}
	if query.Limit > 200 {
		return nil, fmt.Errorf("memory: job page limit exceeds 200: %w", ErrInvalid)
	}
	store, ok := s.store.(JobStore)
	if !ok {
		return nil, ErrUnavailable
	}
	return store.ListJobs(ctx, query)
}

func (s *memoryService) GetJob(ctx context.Context, actor Actor, id string) (Job, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return Job{}, err
	}
	if id == "" {
		return Job{}, fmt.Errorf("memory: job ID is required: %w", ErrInvalid)
	}
	store, ok := s.store.(JobStore)
	if !ok {
		return Job{}, ErrUnavailable
	}
	return store.GetJob(ctx, id)
}

func (s *memoryService) RetryJob(ctx context.Context, actor Actor, id string) (Job, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return Job{}, err
	}
	if id == "" {
		return Job{}, fmt.Errorf("memory: job ID is required: %w", ErrInvalid)
	}
	if s.jobRequester == nil {
		return Job{}, ErrUnavailable
	}
	return s.jobRequester.RetryMemoryJob(ctx, id)
}

func (s *memoryService) Stats(ctx context.Context, actor Actor) (Stats, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return Stats{}, err
	}
	store, ok := s.store.(JobStore)
	if !ok {
		return Stats{}, ErrUnavailable
	}
	return store.Stats(ctx)
}

func (s *memoryService) RequestJob(ctx context.Context, actor Actor, input JobTriggerInput) (Job, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return Job{}, err
	}
	switch input.Kind {
	case JobExtract:
		if input.SessionID == "" || strings.TrimSpace(input.SessionID) != input.SessionID || len(input.SessionID) > 512 || input.BatchID != "" {
			return Job{}, fmt.Errorf("memory: extraction trigger requires a canonical session ID only: %w", ErrInvalid)
		}
	case JobConsolidate:
		if input.BatchID == "" || strings.TrimSpace(input.BatchID) != input.BatchID || len(input.BatchID) > 256 || input.SessionID != "" {
			return Job{}, fmt.Errorf("memory: consolidation trigger requires a batch ID only: %w", ErrInvalid)
		}
	default:
		return Job{}, fmt.Errorf("memory: unsupported trigger kind: %w", ErrInvalid)
	}
	if s.jobRequester == nil {
		return Job{}, ErrUnavailable
	}
	job, err := s.jobRequester.RequestMemoryJob(ctx, input)
	if err != nil {
		return Job{}, err
	}
	if job.ID == "" || job.Kind != input.Kind {
		return Job{}, fmt.Errorf("memory: job requester returned an invalid durable job: %w", ErrUnavailable)
	}
	return job, nil
}

func (s *memoryService) ListRevisions(ctx context.Context, actor Actor, id ItemID, query RevisionQuery) (RevisionPage, error) {
	if err := s.authorizeManagement(actor); err != nil {
		return RevisionPage{}, err
	}
	if strings.TrimSpace(string(id)) == "" {
		return RevisionPage{}, fmt.Errorf("memory: item ID is required: %w", ErrInvalid)
	}
	if query.Limit <= 0 {
		query.Limit = 50
	}
	if query.Limit > 200 {
		return RevisionPage{}, fmt.Errorf("memory: revision page limit exceeds 200: %w", ErrInvalid)
	}
	store, ok := s.store.(RevisionStore)
	if !ok {
		return RevisionPage{}, ErrUnavailable
	}
	items, err := store.ListRevisions(ctx, id, query.After, query.Limit+1)
	if err != nil {
		return RevisionPage{}, err
	}
	page := RevisionPage{Items: items}
	if len(items) > query.Limit {
		page.Items = items[:query.Limit]
		page.NextCursor = fmt.Sprint(page.Items[len(page.Items)-1].Revision)
	}
	return page, nil
}

func validJobStatus(status JobStatus) bool {
	switch status {
	case JobQueued, JobRunning, JobRetryWait, JobSucceeded, JobFailed, JobCancelled:
		return true
	default:
		return false
	}
}

var _ interface {
	ListConflicts(context.Context, Actor, ConflictQuery) ([]Conflict, error)
	GetConflict(context.Context, Actor, string) (Conflict, error)
	ResolveConflict(context.Context, Actor, ResolveConflictInput) (Conflict, error)
	ListJobs(context.Context, Actor, JobQuery) ([]Job, error)
	GetJob(context.Context, Actor, string) (Job, error)
	RetryJob(context.Context, Actor, string) (Job, error)
	Stats(context.Context, Actor) (Stats, error)
	RequestJob(context.Context, Actor, JobTriggerInput) (Job, error)
} = (*memoryService)(nil)
