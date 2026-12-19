package retriever

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

const (
	defaultResultLimit = 20
	maxResultLimit     = 100
)

type Retriever struct {
	owner memory.OwnerID
	store memory.ReadStore
}

func New(owner memory.OwnerID, store memory.ReadStore) *Retriever {
	return &Retriever{owner: owner, store: store}
}

func (r *Retriever) Search(ctx context.Context, query memory.SearchQuery) ([]memory.Item, error) {
	if err := r.owner.Validate(); err != nil {
		return nil, err
	}
	if r.store == nil {
		return nil, fmt.Errorf("memory retriever: store is required: %w", memory.ErrInvalid)
	}
	if err := query.Scope.Validate(); err != nil {
		return nil, err
	}
	if query.Limit < 0 {
		return nil, fmt.Errorf("memory retriever: negative result limit: %w", memory.ErrInvalid)
	}
	for _, category := range query.Categories {
		if err := category.Validate(); err != nil {
			return nil, err
		}
	}
	limit := query.Limit
	if limit == 0 {
		limit = defaultResultLimit
	}
	if limit > maxResultLimit {
		return nil, fmt.Errorf("memory retriever: result limit exceeds %d: %w", maxResultLimit, memory.ErrInvalid)
	}
	if strings.TrimSpace(query.Text) == "" {
		return []memory.Item{}, nil
	}

	candidateQuery := query
	candidateQuery.Limit = maxResultLimit
	items, err := r.store.Search(ctx, candidateQuery)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	type rankedItem struct {
		item  memory.Item
		score float64
	}
	ranked := make([]rankedItem, 0, len(items))
	for _, item := range items {
		if !r.matches(item, query, now) {
			continue
		}
		score := memory.RankItem(item, query.Text, now)
		if score > 0 {
			ranked = append(ranked, rankedItem{item: item, score: score})
		}
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		if !ranked[i].item.UpdatedAt.Equal(ranked[j].item.UpdatedAt) {
			return ranked[i].item.UpdatedAt.After(ranked[j].item.UpdatedAt)
		}
		return ranked[i].item.ID < ranked[j].item.ID
	})
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}
	results := make([]memory.Item, 0, len(ranked))
	for _, result := range ranked {
		results = append(results, result.item)
	}
	return results, nil
}

func (r *Retriever) matches(item memory.Item, query memory.SearchQuery, now time.Time) bool {
	if item.Owner != r.owner || item.Scope != query.Scope {
		return false
	}
	if item.ValidUntil != nil && !item.ValidUntil.After(now) {
		return false
	}
	if len(query.Categories) > 0 && !containsCategory(query.Categories, item.Category) {
		return false
	}
	switch item.Status {
	case memory.ItemActive:
		return true
	case memory.ItemArchived:
		return query.IncludeHistory && item.Category == memory.CategoryTask
	default:
		return false
	}
}

func containsCategory(categories []memory.Category, candidate memory.Category) bool {
	for _, category := range categories {
		if category == candidate {
			return true
		}
	}
	return false
}

var _ memory.Searcher = (*Retriever)(nil)
