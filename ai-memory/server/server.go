package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

const (
	basePath              = "/api/v1/memory"
	maxBodyBytes          = 64 << 10
	maxPageSize           = 200
	maxIdempotencyEntries = 1024
	idempotencyTTL        = 24 * time.Hour
	rateLimit             = 1000
	rateWindow            = time.Minute
)

type Handler struct {
	service memory.Service
	token   []byte

	mu            sync.Mutex
	idempotencyMu sync.Mutex
	requests      map[[32]byte]rateWindowState
	idempotency   map[string]idempotencyResult
}

type rateWindowState struct {
	started time.Time
	count   int
}

type idempotencyResult struct {
	requestHash [32]byte
	itemID      memory.ItemID
	revision    memory.Revision
	expiresAt   time.Time
}

type envelope struct {
	Data  any            `json:"data,omitempty"`
	Error *responseError `json:"error,omitempty"`
	Meta  any            `json:"meta,omitempty"`
}

type responseError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func NewHandler(service memory.Service, token []byte) http.Handler {
	return &Handler{
		service: service, token: append([]byte(nil), token...),
		requests: make(map[[32]byte]rateWindowState), idempotency: make(map[string]idempotencyResult),
	}
}

func (h *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Cache-Control", "no-store")
	if request.Header.Get("Origin") != "" {
		writeError(writer, http.StatusForbidden, "browser_origin_not_allowed", "browser origins are not allowed")
		return
	}
	if !h.authorized(request) {
		writeError(writer, http.StatusUnauthorized, "unauthorized", "a valid bearer credential is required")
		return
	}
	if !h.allowRequest(request.Header.Get("Authorization")) {
		writeError(writer, http.StatusTooManyRequests, "rate_limited", "request limit exceeded")
		return
	}
	if !strings.HasPrefix(request.URL.Path, basePath+"/") {
		writeError(writer, http.StatusNotFound, "not_found", "route not found")
		return
	}
	path := strings.TrimPrefix(request.URL.Path, basePath+"/")
	parts := strings.Split(path, "/")
	if len(parts) == 1 {
		switch parts[0] {
		case "health":
			h.handleHealth(writer, request)
		case "stats":
			h.handleStats(writer, request)
		case "categories":
			h.handleCategories(writer, request)
		case "items":
			h.handleItems(writer, request)
		case "search":
			h.handleSearch(writer, request)
		case "conflicts":
			h.handleConflicts(writer, request)
		case "jobs":
			h.handleJobs(writer, request)
		default:
			writeError(writer, http.StatusNotFound, "not_found", "route not found")
		}
		return
	}
	if parts[0] == "items" {
		h.handleItem(writer, request, parts[1:])
		return
	}
	if parts[0] == "conflicts" {
		h.handleConflict(writer, request, parts[1:])
		return
	}
	if parts[0] == "jobs" {
		h.handleJob(writer, request, parts[1:])
		return
	}
	writeError(writer, http.StatusNotFound, "not_found", "route not found")
}

func (h *Handler) pruneIdempotency(now time.Time) {
	for key, result := range h.idempotency {
		if !result.expiresAt.After(now) {
			delete(h.idempotency, key)
		}
	}
}

func (h *Handler) forgetIdempotency(itemID memory.ItemID) {
	h.idempotencyMu.Lock()
	defer h.idempotencyMu.Unlock()
	for key, result := range h.idempotency {
		if result.itemID == itemID {
			delete(h.idempotency, key)
		}
	}
}

func (h *Handler) authorized(request *http.Request) bool {
	if len(h.token) == 0 {
		return false
	}
	value := request.Header.Get("Authorization")
	if !strings.HasPrefix(value, "Bearer ") {
		return false
	}
	provided := []byte(strings.TrimPrefix(value, "Bearer "))
	return len(provided) == len(h.token) && subtle.ConstantTimeCompare(provided, h.token) == 1
}

func (h *Handler) allowRequest(credential string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	key := sha256.Sum256([]byte(credential))
	now := time.Now()
	state := h.requests[key]
	if state.started.IsZero() || now.Sub(state.started) >= rateWindow {
		state = rateWindowState{started: now}
	}
	if state.count >= rateLimit {
		h.requests[key] = state
		return false
	}
	state.count++
	h.requests[key] = state
	return true
}

func (h *Handler) decode(writer http.ResponseWriter, request *http.Request, target any) bool {
	if request.ContentLength > maxBodyBytes {
		writeError(writer, http.StatusRequestEntityTooLarge, "request_too_large", "request body exceeds the limit")
		return false
	}
	if !strings.HasPrefix(strings.ToLower(request.Header.Get("Content-Type")), "application/json") {
		writeError(writer, http.StatusUnsupportedMediaType, "unsupported_media_type", "application/json is required")
		return false
	}
	request.Body = http.MaxBytesReader(writer, request.Body, maxBodyBytes)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeError(writer, http.StatusRequestEntityTooLarge, "request_too_large", "request body exceeds the limit")
		} else {
			writeError(writer, http.StatusBadRequest, "invalid_json", "request body is invalid")
		}
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeError(writer, http.StatusBadRequest, "invalid_json", "request body has trailing data")
		return false
	}
	return true
}

func parseIfMatch(value string) (memory.Revision, bool) {
	if len(value) < 3 || value[0] != '"' || value[len(value)-1] != '"' {
		return 0, false
	}
	revision, err := strconv.ParseUint(value[1:len(value)-1], 10, 64)
	if err != nil {
		return 0, false
	}
	return memory.Revision(revision), true
}

func actorForRequest(request *http.Request) memory.Actor {
	return memory.Actor{Kind: memory.ActorOperator, ID: "local-http"}
}

func writeJSON(writer http.ResponseWriter, status int, data any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(envelope{Data: data})
}

func writePageJSON(writer http.ResponseWriter, status int, data any, nextCursor string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	var meta any
	if nextCursor != "" {
		meta = struct {
			NextCursor string `json:"next_cursor"`
		}{NextCursor: nextCursor}
	}
	_ = json.NewEncoder(writer).Encode(envelope{Data: data, Meta: meta})
}

func writeError(writer http.ResponseWriter, status int, code, message string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(envelope{Error: &responseError{Code: code, Message: message}})
}

func writeServiceError(writer http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, memory.ErrUnauthorized):
		writeError(writer, http.StatusForbidden, "forbidden", "operation is not authorized")
	case errors.Is(err, memory.ErrNotFound):
		writeError(writer, http.StatusNotFound, "not_found", "resource not found")
	case errors.Is(err, memory.ErrConflict):
		writeError(writer, http.StatusConflict, "conflict", "resource revision changed")
	case errors.Is(err, memory.ErrQueueFull):
		writeError(writer, http.StatusTooManyRequests, "queue_full", "memory job queue is full")
	case errors.Is(err, memory.ErrInvalid), errors.Is(err, memory.ErrUnsupportedScope):
		writeError(writer, http.StatusUnprocessableEntity, "invalid_request", "request is not valid")
	case errors.Is(err, memory.ErrUnavailable), errors.Is(err, memory.ErrClosed):
		writeError(writer, http.StatusServiceUnavailable, "unavailable", "memory service is unavailable")
	default:
		writeError(writer, http.StatusInternalServerError, "internal_error", "memory operation failed")
	}
}
