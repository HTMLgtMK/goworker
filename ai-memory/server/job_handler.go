package server

import (
	"net/http"

	memory "github.com/tinguo/goworker/ai-memory"
)

type jobIDResponse struct {
	JobID string `json:"job_id"`
}

func (h *Handler) handleJobs(writer http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodGet:
		query := request.URL.Query()
		limit, err := parseLimit(query.Get("limit"), 50)
		if err != nil {
			writeError(writer, http.StatusUnprocessableEntity, "invalid_limit", "page limit is invalid")
			return
		}
		status := query.Get("state")
		if status == "" {
			status = query.Get("status")
		}
		jobs, err := h.service.ListJobs(request.Context(), actorForRequest(request), memory.JobQuery{
			Kind: memory.JobKind(query.Get("kind")), Status: memory.JobStatus(status),
			AfterID: query.Get("cursor"), Limit: limit,
		})
		if err != nil {
			writeServiceError(writer, err)
			return
		}
		writeJSON(writer, http.StatusOK, jobs)
	case http.MethodPost:
		var input memory.JobTriggerInput
		if !h.decode(writer, request, &input) {
			return
		}
		job, err := h.service.RequestJob(request.Context(), actorForRequest(request), input)
		if err != nil {
			writeServiceError(writer, err)
			return
		}
		writeJSON(writer, http.StatusAccepted, jobIDResponse{JobID: job.ID})
	default:
		methodNotAllowed(writer)
	}
}

func (h *Handler) handleJob(writer http.ResponseWriter, request *http.Request, parts []string) {
	if len(parts) == 1 && parts[0] != "" && request.Method == http.MethodGet {
		job, err := h.service.GetJob(request.Context(), actorForRequest(request), parts[0])
		if err != nil {
			writeServiceError(writer, err)
			return
		}
		writeJSON(writer, http.StatusOK, job)
		return
	}
	if len(parts) == 2 && parts[0] != "" && parts[1] == "retry" && request.Method == http.MethodPost {
		job, err := h.service.RetryJob(request.Context(), actorForRequest(request), parts[0])
		if err != nil {
			writeMutationError(writer, err)
			return
		}
		writeJSON(writer, http.StatusAccepted, jobIDResponse{JobID: job.ID})
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodPost {
		methodNotAllowed(writer)
		return
	}
	writeError(writer, http.StatusNotFound, "not_found", "job not found")
}
