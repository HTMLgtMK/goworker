package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
	xgw "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func (h *FrontendHandler) registerScheduleMethods(server *aiacp.Server) {
	if !h.scheduler.Available() {
		return
	}
	for _, registration := range []struct {
		method  string
		handler func(context.Context, json.RawMessage) (any, error)
	}{
		{xgw.MethodCronCreate, h.scheduleCreate},
		{xgw.MethodCronList, h.scheduleList},
		{xgw.MethodCronGet, h.scheduleGet},
		{xgw.MethodCronUpdate, h.scheduleUpdate},
		{xgw.MethodCronPause, h.schedulePause},
		{xgw.MethodCronResume, h.scheduleResume},
		{xgw.MethodCronDelete, h.scheduleDelete},
		{xgw.MethodCronRunNow, h.scheduleRunNow},
		{xgw.MethodCronExecutions, h.scheduleExecutions},
	} {
		h.registerXGWMethod(server, registration.method, registration.handler)
	}

}

// Scheduler mutations require an explicitly loaded writable session. Merely
// knowing an ID or selecting some other session is not sufficient. This follows
// ACP's scoped session routing; the Agent tools use trusted Run identity instead.
func (h *FrontendHandler) scheduleAccess(sessionID string, write bool) error {
	if !h.scheduler.Available() {
		return errors.New("scheduler unavailable")
	}
	if sessionID == "" || h.closedForBinding.Load() {
		return errors.New("explicit session required")
	}
	_, bound, readOnly := h.routeFor(sessionID)
	if !bound && !readOnly {
		return errors.New("load the target session before managing schedules")
	}
	if write && readOnly {
		return errors.New("target session is read-only")
	}
	return nil
}
func wireTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
func fromDefinition(sessionID string, d xgw.ScheduleDefinition, defaultToolsDisabled bool) scheduler.Definition {
	return scheduler.Definition{Name: d.Name, SessionID: sessionID, Prompt: d.Prompt, Trigger: scheduler.Trigger{Type: d.Trigger.Type, At: d.Trigger.At, Expression: d.Trigger.Expression, Timezone: d.Trigger.Timezone}, GraceSeconds: d.GraceSeconds, TimeoutSeconds: d.TimeoutSeconds, HostDefaultsDisabled: defaultToolsDisabled, MisfirePolicy: d.MisfirePolicy, OverlapPolicy: d.OverlapPolicy}
}
func toSchedule(v scheduler.Schedule) xgw.ScheduleInfo {
	return xgw.ScheduleInfo{ScheduleDefinition: xgw.ScheduleDefinition{Name: v.Name, Prompt: v.Prompt, Trigger: xgw.ScheduleTrigger{Type: v.Trigger.Type, At: v.Trigger.At, Expression: v.Trigger.Expression, Timezone: v.Trigger.Timezone}, GraceSeconds: v.GraceSeconds, TimeoutSeconds: v.TimeoutSeconds, MisfirePolicy: v.MisfirePolicy, OverlapPolicy: v.OverlapPolicy}, ID: v.ID, SessionID: v.SessionID, Revision: v.Revision, Enabled: v.Enabled, Deleted: v.Deleted, NextRunAt: wireTime(v.NextRunAt), PauseReason: v.PauseReason, CreatedAt: v.CreatedAt, UpdatedAt: v.UpdatedAt}
}
func toExecution(e scheduler.Execution) xgw.ScheduleExecutionInfo {
	return xgw.ScheduleExecutionInfo{ID: e.ID, ScheduleID: e.ScheduleID, SessionID: e.SessionID, ScheduleRevision: e.ScheduleRevision, RunID: e.RunID, State: string(e.State), Reason: e.Reason, ScheduledAt: e.ScheduledAt, StartedAt: wireTime(e.StartedAt), FinishedAt: wireTime(e.FinishedAt)}
}
func decodeSchedule[T any](raw json.RawMessage) (T, error) {
	var req T
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(&req)
	if err != nil {
		return req, xgwError("scheduler: invalid params: %v", err)
	}
	return req, nil
}
func scheduleError(err error) error { return xgwError("scheduler: %v", err) }
func (h *FrontendHandler) scheduleCreate(ctx context.Context, raw json.RawMessage) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleCreateParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, true); err != nil {
		return nil, scheduleError(err)
	}
	v, err := h.scheduler.Create(ctx, fromDefinition(req.SessionID, req.Definition, h.mobileClientEnabled()))
	if err != nil {
		return nil, scheduleError(err)
	}
	return toSchedule(v), nil
}
func (h *FrontendHandler) scheduleList(_ context.Context, raw json.RawMessage) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleListParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, false); err != nil {
		return nil, scheduleError(err)
	}
	vs, err := h.scheduler.List(req.SessionID)
	if err != nil {
		return nil, scheduleError(err)
	}
	out := xgw.ScheduleListResult{Schedules: []xgw.ScheduleInfo{}}
	for _, v := range vs {
		out.Schedules = append(out.Schedules, toSchedule(v))
	}
	return out, nil
}
func (h *FrontendHandler) scheduleGet(_ context.Context, raw json.RawMessage) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleRefParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, false); err != nil {
		return nil, scheduleError(err)
	}
	v, err := h.scheduler.Get(req.SessionID, req.ScheduleID)
	if err != nil {
		return nil, scheduleError(err)
	}
	return toSchedule(v), nil
}
func (h *FrontendHandler) scheduleUpdate(ctx context.Context, raw json.RawMessage) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleUpdateParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, true); err != nil {
		return nil, scheduleError(err)
	}
	v, err := h.scheduler.Update(ctx, req.SessionID, req.ScheduleID, req.ExpectedRevision, fromDefinition(req.SessionID, req.Definition, h.mobileClientEnabled()))
	if err != nil {
		return nil, scheduleError(err)
	}
	return toSchedule(v), nil
}
func (h *FrontendHandler) scheduleMutation(ctx context.Context, raw json.RawMessage, action string) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleMutationParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, action == "resume"); err != nil {
		return nil, scheduleError(err)
	}
	var v scheduler.Schedule
	switch action {
	case "pause":
		v, err = h.scheduler.Pause(req.SessionID, req.ScheduleID, req.ExpectedRevision)
	case "resume":
		v, err = h.scheduler.Resume(ctx, req.SessionID, req.ScheduleID, req.ExpectedRevision)
	case "delete":
		v, err = h.scheduler.Delete(req.SessionID, req.ScheduleID, req.ExpectedRevision)
	default:
		return nil, scheduleError(errors.New("unknown mutation"))
	}
	if err != nil {
		return nil, scheduleError(err)
	}
	return toSchedule(v), nil
}
func (h *FrontendHandler) schedulePause(ctx context.Context, raw json.RawMessage) (any, error) {
	return h.scheduleMutation(ctx, raw, "pause")
}
func (h *FrontendHandler) scheduleResume(ctx context.Context, raw json.RawMessage) (any, error) {
	return h.scheduleMutation(ctx, raw, "resume")
}
func (h *FrontendHandler) scheduleDelete(ctx context.Context, raw json.RawMessage) (any, error) {
	return h.scheduleMutation(ctx, raw, "delete")
}
func (h *FrontendHandler) scheduleRunNow(_ context.Context, raw json.RawMessage) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleRunNowParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, true); err != nil {
		return nil, scheduleError(err)
	}
	e, err := h.scheduler.RunNow(req.SessionID, req.ScheduleID, req.RequestID)
	if err != nil {
		return nil, scheduleError(err)
	}
	return toExecution(e), nil
}
func (h *FrontendHandler) scheduleExecutions(_ context.Context, raw json.RawMessage) (any, error) {
	req, err := decodeSchedule[xgw.ScheduleRefParams](raw)
	if err != nil {
		return nil, err
	}
	if err = h.scheduleAccess(req.SessionID, false); err != nil {
		return nil, scheduleError(err)
	}
	es, err := h.scheduler.Executions(req.SessionID, req.ScheduleID)
	if err != nil {
		return nil, scheduleError(err)
	}
	out := xgw.ScheduleExecutionsResult{Executions: []xgw.ScheduleExecutionInfo{}}
	for _, e := range es {
		out.Executions = append(out.Executions, toExecution(e))
	}
	return out, nil
}
