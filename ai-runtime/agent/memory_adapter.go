package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
)

// memoryClientAdapter 把 ai-memory 的 *Client 适配成 middlewares.MemoryClient。
// ai-core 零 memory 依赖，具体实现由 ai-runtime 注入。
type memoryClientAdapter struct {
	client *memory.Client
}

func (a *memoryClientAdapter) Search(ctx context.Context, query string, taskTopK, factTopK int) ([]middlewares.MemoryResult, error) {
	results, err := a.client.Search(ctx, query, taskTopK, factTopK)
	if err != nil {
		return nil, err
	}
	out := make([]middlewares.MemoryResult, 0, len(results))
	for _, r := range results {
		mr := middlewares.MemoryResult{Score: r.Score}
		switch {
		case r.Task != nil:
			mr.Task = &middlewares.MemoryTask{
				ID:        r.Task.ID,
				Title:     r.Task.Title,
				Summary:   r.Task.Summary,
				NextSteps: r.Task.NextSteps,
				Status:    r.Task.Status,
			}
		case r.Fact != nil:
			mr.Fact = &middlewares.MemoryFact{
				Topic:   r.Fact.Topic,
				Content: r.Fact.Content,
			}
		}
		out = append(out, mr)
	}
	return out, nil
}

type memoryServiceAdapter struct {
	reader memory.RunReaderCapability
	access RunMemoryAccess
}

func newMemoryServiceAdapter(reader memory.RunReaderCapability, access RunMemoryAccess) *memoryServiceAdapter {
	return &memoryServiceAdapter{reader: reader, access: access}
}

func (a *memoryServiceAdapter) Search(ctx context.Context, query string, taskTopK, factTopK int) ([]middlewares.MemoryResult, error) {
	return SearchRunMemory(ctx, a.reader, a.access, query, taskTopK, factTopK, false)
}

func SearchRunMemory(ctx context.Context, reader memory.RunReaderCapability, access RunMemoryAccess, query string, taskTopK, factTopK int, includeTaskHistory bool) ([]middlewares.MemoryResult, error) {
	if reader == nil {
		return nil, fmt.Errorf("memory: run reader is unavailable: %w", memory.ErrUnauthorized)
	}
	if err := access.Validate(); err != nil {
		return nil, err
	}
	text := strings.TrimSpace(query)
	if text == "" {
		return nil, fmt.Errorf("memory: search query is required: %w", memory.ErrInvalid)
	}

	results := make([]middlewares.MemoryResult, 0, positiveLimit(taskTopK)+positiveLimit(factTopK))
	if taskTopK > 0 {
		items, err := reader.SearchRun(ctx, access.Actor, access.Grant, memory.SearchQuery{
			Text: text, Scope: access.Scope, Categories: []memory.Category{memory.CategoryTask},
			Limit: taskTopK, IncludeHistory: includeTaskHistory,
		})
		if err != nil {
			return nil, fmt.Errorf("memory: search run tasks: %w", err)
		}
		results = append(results, projectRunMemoryItems(items)...)
	}
	if factTopK > 0 {
		items, err := reader.SearchRun(ctx, access.Actor, access.Grant, memory.SearchQuery{
			Text: text, Scope: access.Scope,
			Categories: []memory.Category{
				memory.CategoryProfile, memory.CategoryPreference, memory.CategoryKnowledge,
				memory.CategoryExperience, memory.CategoryLegacy,
			},
			Limit: factTopK,
		})
		if err != nil {
			return nil, fmt.Errorf("memory: search run facts: %w", err)
		}
		results = append(results, projectRunMemoryItems(items)...)
	}
	sort.SliceStable(results, func(i, j int) bool {
		return results[i].Score > results[j].Score
	})
	return results, nil
}

func positiveLimit(limit int) int {
	if limit < 1 {
		return 0
	}
	return limit
}

func projectRunMemoryItems(items []memory.RunSearchResult) []middlewares.MemoryResult {
	results := make([]middlewares.MemoryResult, 0, len(items))
	for _, result := range items {
		item := result.Item
		switch item.Category {
		case memory.CategoryTask:
			var projection struct {
				Summary   string   `json:"summary"`
				NextSteps []string `json:"next_steps"`
			}
			_ = json.Unmarshal(item.Value, &projection)
			status := "open"
			if item.Status == memory.ItemArchived {
				status = "closed"
			}
			id := strings.TrimPrefix(string(item.ID), "legacy:task:")
			results = append(results, middlewares.MemoryResult{Score: result.Score, Task: &middlewares.MemoryTask{
				ID: id, Title: item.Content, Summary: projection.Summary, NextSteps: projection.NextSteps, Status: status,
			}})
		case memory.CategoryProfile, memory.CategoryPreference, memory.CategoryKnowledge, memory.CategoryExperience, memory.CategoryLegacy:
			topic := item.Key
			if item.Category == memory.CategoryLegacy {
				var projection struct {
					Topic string `json:"topic"`
				}
				_ = json.Unmarshal(item.Value, &projection)
				topic = projection.Topic
			}
			results = append(results, middlewares.MemoryResult{Score: result.Score, Fact: &middlewares.MemoryFact{
				Topic: topic, Content: item.Content,
			}})
		}
	}
	return results
}
