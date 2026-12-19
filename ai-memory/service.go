package memory

import (
	"context"
	"fmt"
	"strings"
)

type Service interface {
	ReaderCapability
	ManagementCapability
	EvidenceNotifier
}

type ServiceOptions struct {
	Searcher Searcher
	Notifier EvidenceNotifier
}

type memoryService struct {
	owner    OwnerID
	store    ServiceStore
	searcher Searcher
	notifier EvidenceNotifier
}

func NewService(owner OwnerID, store ServiceStore, options ...ServiceOptions) (Service, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	if store == nil {
		return nil, fmt.Errorf("memory: store is required: %w", ErrInvalid)
	}
	if store.OwnerID() != owner {
		return nil, fmt.Errorf("memory: store belongs to another owner: %w", ErrOwnerMismatch)
	}
	if len(options) != 1 {
		return nil, fmt.Errorf("memory: exactly one service options value is required: %w", ErrInvalid)
	}
	configured := options[0]
	if configured.Searcher == nil {
		return nil, fmt.Errorf("memory: searcher is required: %w", ErrInvalid)
	}
	return &memoryService{owner: owner, store: store, searcher: configured.Searcher, notifier: configured.Notifier}, nil
}

func (s *memoryService) Search(ctx context.Context, actor Actor, query SearchQuery) ([]Item, error) {
	if err := authorizeRead(actor); err != nil {
		return nil, err
	}
	if err := actor.Validate(); err != nil {
		return nil, err
	}
	if err := query.Scope.Validate(); err != nil {
		return nil, err
	}
	if actor.Kind == ActorRun && query.Scope.Kind == ScopeSession && actor.ID != query.Scope.ID {
		return nil, fmt.Errorf("memory: run cannot read another session: %w", ErrUnauthorized)
	}
	if err := validateSearchQuery(query); err != nil {
		return nil, err
	}
	items, err := s.searcher.Search(ctx, query)
	if err != nil {
		return nil, err
	}
	for _, item := range items {
		if item.Owner != s.owner {
			return nil, fmt.Errorf("memory: store returned item for another owner: %w", ErrOwnerMismatch)
		}
	}
	return items, nil
}

func (s *memoryService) Remember(ctx context.Context, actor Actor, input ManualInput) (Item, error) {
	if err := authorizeManagement(actor); err != nil {
		return Item{}, err
	}
	if err := actor.Validate(); err != nil {
		return Item{}, err
	}
	input, err := normalizeManualInput(input)
	if err != nil {
		return Item{}, err
	}
	item, err := s.store.Remember(ctx, input)
	if err != nil {
		return Item{}, err
	}
	if item.Owner != s.owner {
		return Item{}, fmt.Errorf("memory: store returned item for another owner: %w", ErrOwnerMismatch)
	}
	return item, nil
}

func (s *memoryService) Update(ctx context.Context, actor Actor, input UpdateInput) (Item, error) {
	if err := authorizeManagement(actor); err != nil {
		return Item{}, err
	}
	if err := actor.Validate(); err != nil {
		return Item{}, err
	}
	if strings.TrimSpace(string(input.ItemID)) == "" || input.ExpectedRevision == 0 {
		return Item{}, fmt.Errorf("memory: item ID and expected revision are required: %w", ErrInvalid)
	}
	manual, err := normalizeManualInput(input.ManualInput)
	if err != nil {
		return Item{}, err
	}
	input.ManualInput = manual
	item, err := s.store.Update(ctx, input)
	if err != nil {
		return Item{}, err
	}
	if item.Owner != s.owner {
		return Item{}, fmt.Errorf("memory: store returned item for another owner: %w", ErrOwnerMismatch)
	}
	return item, nil
}

func (s *memoryService) Archive(ctx context.Context, actor Actor, id ItemID, revision Revision) (Item, error) {
	if err := authorizeManagement(actor); err != nil {
		return Item{}, err
	}
	if err := actor.Validate(); err != nil {
		return Item{}, err
	}
	if strings.TrimSpace(string(id)) == "" || revision == 0 {
		return Item{}, fmt.Errorf("memory: item ID and expected revision are required: %w", ErrInvalid)
	}
	item, err := s.store.Archive(ctx, id, revision)
	if err != nil {
		return Item{}, err
	}
	if item.Owner != s.owner {
		return Item{}, fmt.Errorf("memory: store returned item for another owner: %w", ErrOwnerMismatch)
	}
	return item, nil
}

func (s *memoryService) Forget(ctx context.Context, actor Actor, id ItemID, revision Revision) error {
	if err := authorizeManagement(actor); err != nil {
		return err
	}
	if err := actor.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(string(id)) == "" || revision == 0 {
		return fmt.Errorf("memory: item ID and expected revision are required: %w", ErrInvalid)
	}
	return s.store.Forget(ctx, id, revision)
}

func (s *memoryService) NotifyCommitted(ctx context.Context, signal EvidenceSignal) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(signal.SessionID) == "" {
		return fmt.Errorf("memory: session ID is required: %w", ErrInvalid)
	}
	if s.notifier == nil {
		return fmt.Errorf("memory: evidence notifier is unavailable")
	}
	return s.notifier.NotifyCommitted(ctx, signal)
}

var _ Service = (*memoryService)(nil)
