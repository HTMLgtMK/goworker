package server

import (
	"net/http"

	memory "github.com/tinguo/goworker/ai-memory"
)

func (h *Handler) handleHealth(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		methodNotAllowed(writer)
		return
	}
	if _, err := h.service.Stats(request.Context(), actorForRequest(request)); err != nil {
		writeServiceError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Ready bool `json:"ready"`
	}{Ready: true})
}

func (h *Handler) handleStats(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		methodNotAllowed(writer)
		return
	}
	stats, err := h.service.Stats(request.Context(), actorForRequest(request))
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, stats)
}

func (h *Handler) handleCategories(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		methodNotAllowed(writer)
		return
	}
	stats, err := h.service.Stats(request.Context(), actorForRequest(request))
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	categories := []memory.Category{
		memory.CategoryProfile, memory.CategoryPreference, memory.CategoryKnowledge,
		memory.CategoryExperience, memory.CategoryTask,
	}
	writeJSON(writer, http.StatusOK, struct {
		Categories []memory.Category       `json:"categories"`
		Counts     map[memory.Category]int `json:"counts"`
	}{Categories: categories, Counts: stats.CategoryCounts})
}

func methodNotAllowed(writer http.ResponseWriter) {
	writer.Header().Set("Allow", "GET, POST, PATCH, DELETE")
	writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed", "method is not allowed")
}
