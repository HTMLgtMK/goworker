package server

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

type createItemRequest struct {
	Key      string          `json:"key,omitempty"`
	Category memory.Category `json:"category"`
	Scope    memory.Scope    `json:"scope"`
	Content  string          `json:"content,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
	Tags     []string        `json:"tags,omitempty"`
}

type patchItemRequest struct {
	Content *string          `json:"content,omitempty"`
	Value   *json.RawMessage `json:"value,omitempty"`
	Tags    *[]string        `json:"tags,omitempty"`
}

type searchRequest struct {
	Query          string            `json:"query,omitempty"`
	Text           string            `json:"text,omitempty"`
	Scope          memory.Scope      `json:"scope"`
	Categories     []memory.Category `json:"categories,omitempty"`
	Limit          int               `json:"limit,omitempty"`
	IncludeHistory bool              `json:"include_history,omitempty"`
}

type itemMutationResponse struct {
	ID       memory.ItemID   `json:"id"`
	Revision memory.Revision `json:"revision"`
}

func (h *Handler) handleItems(writer http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodGet:
		h.listItems(writer, request)
	case http.MethodPost:
		h.createItem(writer, request)
	default:
		methodNotAllowed(writer)
	}
}

func (h *Handler) listItems(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	limit, err := parseLimit(query.Get("limit"), 50)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, "invalid_limit", "page limit is invalid")
		return
	}
	scope, err := parseScope(query.Get("scope"), query.Get("scope_id"))
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	search := memory.SearchQuery{Scope: scope, Text: query.Get("q"), Limit: limit, IncludeHistory: query.Get("status") == "archived"}
	if category := query.Get("category"); category != "" {
		search.Categories = []memory.Category{memory.Category(category)}
	}
	items, err := h.service.List(request.Context(), actorForRequest(request), search)
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, items)
}

func (h *Handler) createItem(writer http.ResponseWriter, request *http.Request) {
	var input createItemRequest
	if !h.decode(writer, request, &input) {
		return
	}
	idempotencyKey := strings.TrimSpace(request.Header.Get("Idempotency-Key"))
	if len(idempotencyKey) > 128 {
		writeError(writer, http.StatusUnprocessableEntity, "invalid_idempotency_key", "idempotency key is invalid")
		return
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		writeError(writer, http.StatusBadRequest, "invalid_json", "request body is invalid")
		return
	}
	requestHash := sha256.Sum256(encoded)
	if idempotencyKey != "" {
		h.idempotencyMu.Lock()
		defer h.idempotencyMu.Unlock()
		h.pruneIdempotency(time.Now())
		result, exists := h.idempotency[idempotencyKey]
		if exists {
			if result.requestHash != requestHash {
				writeError(writer, http.StatusConflict, "idempotency_conflict", "idempotency key was used with a different request")
				return
			}
			setETag(writer, result.revision)
			writeJSON(writer, http.StatusCreated, itemMutationResponse{ID: result.itemID, Revision: result.revision})
			return
		}
		if len(h.idempotency) >= maxIdempotencyEntries {
			writeError(writer, http.StatusTooManyRequests, "idempotency_capacity", "idempotency replay capacity is temporarily full")
			return
		}
	}
	item, err := h.service.Remember(request.Context(), actorForRequest(request), memory.ManualInput{
		Key: input.Key, Category: input.Category, Scope: input.Scope,
		Content: input.Content, Value: input.Value, Tags: input.Tags,
	})
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	if idempotencyKey != "" {
		h.idempotency[idempotencyKey] = idempotencyResult{
			requestHash: requestHash, itemID: item.ID, revision: item.Revision, expiresAt: time.Now().Add(idempotencyTTL),
		}
	}
	setETag(writer, item.Revision)
	writeJSON(writer, http.StatusCreated, itemMutationResponse{ID: item.ID, Revision: item.Revision})
}

func (h *Handler) handleSearch(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		methodNotAllowed(writer)
		return
	}
	var input searchRequest
	if !h.decode(writer, request, &input) {
		return
	}
	if input.Limit > maxPageSize {
		writeError(writer, http.StatusUnprocessableEntity, "invalid_limit", "page limit is invalid")
		return
	}
	text := input.Query
	if text == "" {
		text = input.Text
	}
	query := memory.SearchQuery{
		Text: text, Scope: input.Scope, Categories: input.Categories,
		Limit: input.Limit, IncludeHistory: input.IncludeHistory,
	}
	results, err := h.service.Search(request.Context(), actorForRequest(request), query)
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, results)
}

func (h *Handler) handleItem(writer http.ResponseWriter, request *http.Request, parts []string) {
	if len(parts) == 0 || parts[0] == "" {
		writeError(writer, http.StatusNotFound, "not_found", "item not found")
		return
	}
	id := memory.ItemID(parts[0])
	if len(parts) == 2 && parts[1] == "archive" {
		h.archiveItem(writer, request, id)
		return
	}
	if len(parts) == 2 && parts[1] == "revisions" {
		if request.Method != http.MethodGet {
			methodNotAllowed(writer)
			return
		}
		limit, err := parseLimit(request.URL.Query().Get("limit"), 50)
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, "invalid_limit", "page limit is invalid")
			return
		}
		after, err := parseRevisionCursor(request.URL.Query().Get("cursor"))
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, "invalid_cursor", "revision cursor is invalid")
			return
		}
		capability, ok := h.service.(memory.RevisionCapability)
		if !ok {
			writeError(writer, http.StatusServiceUnavailable, "unavailable", "revision history is unavailable")
			return
		}
		page, err := capability.ListRevisions(request.Context(), actorForRequest(request), id, memory.RevisionQuery{After: after, Limit: limit})
		if err != nil {
			writeServiceError(writer, err)
			return
		}
		writePageJSON(writer, http.StatusOK, page.Items, page.NextCursor)
		return
	}
	if len(parts) != 1 {
		writeError(writer, http.StatusNotFound, "not_found", "route not found")
		return
	}
	switch request.Method {
	case http.MethodGet:
		item, err := h.service.Get(request.Context(), actorForRequest(request), id)
		if err != nil {
			writeServiceError(writer, err)
			return
		}
		setETag(writer, item.Revision)
		writeJSON(writer, http.StatusOK, item)
	case http.MethodPatch:
		h.updateItem(writer, request, id)
	case http.MethodDelete:
		revision, ok := requiredRevision(writer, request)
		if !ok {
			return
		}
		if err := h.service.Forget(request.Context(), actorForRequest(request), id, revision); err != nil {
			writeMutationError(writer, err)
			return
		}
		h.forgetIdempotency(id)
		writer.WriteHeader(http.StatusNoContent)
	default:
		methodNotAllowed(writer)
	}
}

func (h *Handler) updateItem(writer http.ResponseWriter, request *http.Request, id memory.ItemID) {
	revision, ok := requiredRevision(writer, request)
	if !ok {
		return
	}
	var patch patchItemRequest
	if !h.decode(writer, request, &patch) {
		return
	}
	actor := actorForRequest(request)
	current, err := h.service.Get(request.Context(), actor, id)
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	input := memory.ManualInput{Key: current.Key, Category: current.Category, Scope: current.Scope, Content: current.Content, Value: current.Value, Tags: current.Tags}
	if patch.Content != nil {
		input.Content = *patch.Content
	}
	if patch.Value != nil {
		input.Value = *patch.Value
	}
	if patch.Tags != nil {
		input.Tags = *patch.Tags
	}
	updated, err := h.service.Update(request.Context(), actor, memory.UpdateInput{ItemID: id, ExpectedRevision: revision, ManualInput: input})
	if err != nil {
		writeMutationError(writer, err)
		return
	}
	setETag(writer, updated.Revision)
	writeJSON(writer, http.StatusOK, itemMutationResponse{ID: updated.ID, Revision: updated.Revision})
}

func (h *Handler) archiveItem(writer http.ResponseWriter, request *http.Request, id memory.ItemID) {
	if request.Method != http.MethodPost {
		methodNotAllowed(writer)
		return
	}
	revision, ok := requiredRevision(writer, request)
	if !ok {
		return
	}
	archived, err := h.service.Archive(request.Context(), actorForRequest(request), id, revision)
	if err != nil {
		writeMutationError(writer, err)
		return
	}
	setETag(writer, archived.Revision)
	writeJSON(writer, http.StatusOK, itemMutationResponse{ID: archived.ID, Revision: archived.Revision})
}

func parseRevisionCursor(value string) (memory.Revision, error) {
	if value == "" {
		return 0, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil || parsed == 0 {
		return 0, memory.ErrInvalid
	}
	return memory.Revision(parsed), nil
}

func requiredRevision(writer http.ResponseWriter, request *http.Request) (memory.Revision, bool) {
	value := request.Header.Get("If-Match")
	if value == "" {
		writeError(writer, http.StatusPreconditionRequired, "if_match_required", "If-Match is required")
		return 0, false
	}
	revision, ok := parseIfMatch(value)
	if !ok {
		writeError(writer, http.StatusUnprocessableEntity, "invalid_if_match", "If-Match must contain a quoted revision")
		return 0, false
	}
	if revision == 0 {
		writeError(writer, http.StatusPreconditionFailed, "revision_mismatch", "item revision changed")
		return 0, false
	}
	return revision, true
}

func writeMutationError(writer http.ResponseWriter, err error) {
	if errors.Is(err, memory.ErrConflict) {
		writeError(writer, http.StatusPreconditionFailed, "revision_mismatch", "item revision changed")
		return
	}
	writeServiceError(writer, err)
}

func parseLimit(value string, defaultValue int) (int, error) {
	if value == "" {
		return defaultValue, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit < 1 || limit > maxPageSize {
		return 0, memory.ErrInvalid
	}
	return limit, nil
}

func parseScope(kind, id string) (memory.Scope, error) {
	switch kind {
	case "", "global":
		if id != "" {
			return memory.Scope{}, memory.ErrInvalid
		}
		return memory.Scope{Kind: memory.ScopeGlobal}, nil
	case "session":
		return memory.Scope{Kind: memory.ScopeSession, ID: id}, memory.Scope{Kind: memory.ScopeSession, ID: id}.Validate()
	default:
		return memory.Scope{}, memory.ErrUnsupportedScope
	}
}

func setETag(writer http.ResponseWriter, revision memory.Revision) {
	writer.Header().Set("ETag", `"`+strconv.FormatUint(uint64(revision), 10)+`"`)
}
