package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

// scheduleTools only allow the immutable manager-issued session identity. The
// model cannot select another session, set execution authority, or manufacture
// a caller connection. Mutations require explicit HITL; a scheduled Run cannot
// recursively create or alter schedules even when existing session grants allow
// other operations.
func scheduleTools(s *scheduler.Service, readOnly bool) []core.Tool {
	str := map[string]any{"type": "string"}
	number := map[string]any{"type": "integer"}
	trigger := map[string]any{"type": "object", "description": "For once use type and at; timezone is optional and does not override at's offset. For cron put type, expression and timezone inside trigger; omit at.", "properties": map[string]any{
		"type":       map[string]any{"type": "string", "enum": []string{"once", "cron"}},
		"at":         map[string]any{"type": "string", "description": "Required for once only: future absolute RFC3339 timestamp including date, seconds and UTC offset (or Z). Omit for cron."},
		"expression": map[string]any{"type": "string", "description": "Required for cron only: five-field cron expression. Omit for once."},
		"timezone":   map[string]any{"type": "string", "description": "Required for cron: explicit IANA timezone, e.g. Asia/Shanghai. Optional for once; at's offset determines the instant."},
	}, "required": []string{"type"}, "additionalProperties": false}
	definition := map[string]any{"type": "object", "properties": map[string]any{
		"name": str, "prompt": str, "trigger": trigger, "grace_seconds": number, "timeout_seconds": number, "misfire_policy": map[string]any{"type": "string", "enum": []string{"skip", "fire_once"}}, "overlap_policy": map[string]any{"type": "string", "enum": []string{"skip"}},
	}, "required": []string{"name", "prompt", "trigger"}, "additionalProperties": false}
	type args struct {
		Definition scheduler.Definition `json:"definition"`
		ScheduleID string               `json:"schedule_id"`
		Revision   uint64               `json:"expected_revision"`
	}
	makeTool := func(name, desc string, required []string, properties map[string]any, mutating bool, fn func(context.Context, string, args) (any, error)) core.Tool {
		metadata := map[string]string{sandbox.ToolMetadataRiskLevel: "low"}
		if mutating {
			metadata[sandbox.ToolMetadataRiskLevel] = "medium"
			metadata[sandbox.ToolMetadataRequiresPermission] = "true"
			metadata["permission_policy"] = "always_hitl"
		}
		return core.Tool{Name: name, Description: desc, Parameters: map[string]any{"type": "object", "properties": properties, "required": required, "additionalProperties": false},
			Metadata: metadata, Execute: func(ctx context.Context, input map[string]any) (string, error) {
				identity, ok := runtimeagent.RunIdentityFromContext(ctx)
				if !ok {
					return "", errors.New("scheduler: managed session required")
				}
				if mutating && identity.InputMetadata.Source == inputSourceScheduled {
					return "", errors.New("scheduler: scheduled runs cannot change schedules")
				}
				raw, err := json.Marshal(input)
				if err != nil {
					return "", err
				}
				var v args
				decoder := json.NewDecoder(bytes.NewReader(raw))
				decoder.DisallowUnknownFields()
				if err = decoder.Decode(&v); err != nil {
					return "", fmt.Errorf("cron: invalid arguments: %w; at, expression and timezone belong inside definition.trigger", err)
				}
				if v.Definition.SessionID != "" && v.Definition.SessionID != identity.SessionID {
					return "", errors.New("scheduler: target session must be current managed session")
				}
				v.Definition.SessionID = identity.SessionID
				v.Definition.HostDefaultsDisabled = identity.HostDefaultsDisabled
				result, err := fn(ctx, identity.SessionID, v)
				if err != nil {
					return "", err
				}
				raw, err = json.Marshal(result)
				return string(raw), err
			}}
	}
	ref := map[string]any{"schedule_id": str, "expected_revision": number}
	tools := []core.Tool{
		makeTool("cron_create", "Create a one-time or recurring task in the current session, only when the user explicitly requests it. For once, use a future timestamp with an offset; omit expression. For cron, put expression and explicit IANA timezone inside definition.trigger.", []string{"definition"}, map[string]any{"definition": definition}, true, func(ctx context.Context, _ string, a args) (any, error) { return s.Create(ctx, a.Definition) }),
		makeTool("cron_list", "List scheduled tasks belonging to the current session.", []string{}, map[string]any{}, false, func(_ context.Context, sid string, _ args) (any, error) { return s.List(sid) }),
		makeTool("cron_update", "Replace a schedule's definition, with its current revision.", []string{"schedule_id", "expected_revision", "definition"}, map[string]any{"schedule_id": str, "expected_revision": number, "definition": definition}, true, func(ctx context.Context, sid string, a args) (any, error) {
			return s.Update(ctx, sid, a.ScheduleID, a.Revision, a.Definition)
		}),
		makeTool("cron_pause", "Pause future executions of a schedule.", []string{"schedule_id", "expected_revision"}, ref, true, func(_ context.Context, sid string, a args) (any, error) {
			return s.Pause(sid, a.ScheduleID, a.Revision)
		}),
		makeTool("cron_resume", "Resume future executions of a schedule.", []string{"schedule_id", "expected_revision"}, ref, true, func(ctx context.Context, sid string, a args) (any, error) {
			return s.Resume(ctx, sid, a.ScheduleID, a.Revision)
		}),
		makeTool("cron_delete", "Delete future executions of a schedule, retaining completed history.", []string{"schedule_id", "expected_revision"}, ref, true, func(_ context.Context, sid string, a args) (any, error) {
			return s.Delete(sid, a.ScheduleID, a.Revision)
		}),
	}
	if readOnly {
		return []core.Tool{tools[1]}
	}
	return tools
}
