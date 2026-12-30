package server

import (
	"net/http"

	memory "github.com/tinguo/goworker/ai-memory"
)

type resolveConflictRequest struct {
	ExpectedConflictRevision memory.Revision           `json:"expected_conflict_revision"`
	ExpectedTargetRevision   memory.Revision           `json:"expected_target_revision,omitempty"`
	Resolution               memory.ConflictResolution `json:"resolution"`
	Input                    *memory.ManualInput       `json:"input,omitempty"`
}

func (h *Handler) handleConflicts(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		methodNotAllowed(writer)
		return
	}
	query := request.URL.Query()
	limit, err := parseLimit(query.Get("limit"), 50)
	if err != nil {
		writeError(writer, http.StatusUnprocessableEntity, "invalid_limit", "page limit is invalid")
		return
	}
	conflicts, err := h.service.ListConflicts(request.Context(), actorForRequest(request), memory.ConflictQuery{
		Status: memory.ConflictStatus(query.Get("status")), AfterID: query.Get("cursor"), Limit: limit,
	})
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, conflicts)
}

func (h *Handler) handleConflict(writer http.ResponseWriter, request *http.Request, parts []string) {
	if len(parts) == 0 || parts[0] == "" {
		writeError(writer, http.StatusNotFound, "not_found", "conflict not found")
		return
	}
	if len(parts) == 2 && parts[1] == "resolve" {
		if request.Method != http.MethodPost {
			methodNotAllowed(writer)
			return
		}
		var input resolveConflictRequest
		if !h.decode(writer, request, &input) {
			return
		}
		resolved, err := h.service.ResolveConflict(request.Context(), actorForRequest(request), memory.ResolveConflictInput{
			ConflictID: parts[0], ExpectedConflictRevision: input.ExpectedConflictRevision,
			ExpectedTargetRevision: input.ExpectedTargetRevision, Resolution: input.Resolution, Input: input.Input,
		})
		if err != nil {
			writeMutationError(writer, err)
			return
		}
		writeJSON(writer, http.StatusOK, resolved)
		return
	}
	if len(parts) != 1 || request.Method != http.MethodGet {
		methodNotAllowed(writer)
		return
	}
	conflict, err := h.service.GetConflict(request.Context(), actorForRequest(request), parts[0])
	if err != nil {
		writeServiceError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, conflict)
}
