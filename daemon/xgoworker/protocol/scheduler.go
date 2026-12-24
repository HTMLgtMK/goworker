package protocol

import "time"

const (
	MethodCronCreate     = "x-goworker/cron/create"
	MethodCronList       = "x-goworker/cron/list"
	MethodCronGet        = "x-goworker/cron/get"
	MethodCronUpdate     = "x-goworker/cron/update"
	MethodCronPause      = "x-goworker/cron/pause"
	MethodCronResume     = "x-goworker/cron/resume"
	MethodCronDelete     = "x-goworker/cron/delete"
	MethodCronRunNow     = "x-goworker/cron/run-now"
	MethodCronExecutions = "x-goworker/cron/executions"
)

type ScheduleTrigger struct {
	Type       string    `json:"type"`
	At         time.Time `json:"at,omitempty"`
	Expression string    `json:"expression,omitempty"`
	Timezone   string    `json:"timezone,omitempty"`
}
type ScheduleDefinition struct {
	Name           string          `json:"name"`
	Prompt         string          `json:"prompt"`
	Trigger        ScheduleTrigger `json:"trigger"`
	GraceSeconds   int             `json:"graceSeconds,omitempty"`
	TimeoutSeconds int             `json:"timeoutSeconds,omitempty"`
	MisfirePolicy  string          `json:"misfirePolicy,omitempty"`
	OverlapPolicy  string          `json:"overlapPolicy,omitempty"`
}

type ScheduleCreateParams struct {
	SessionID  string             `json:"sessionId"`
	Definition ScheduleDefinition `json:"definition"`
}
type ScheduleListParams struct {
	SessionID string `json:"sessionId"`
}
type ScheduleRefParams struct {
	SessionID  string `json:"sessionId"`
	ScheduleID string `json:"scheduleId"`
}
type ScheduleMutationParams struct {
	ScheduleRefParams
	ExpectedRevision uint64 `json:"expectedRevision"`
}
type ScheduleUpdateParams struct {
	ScheduleMutationParams
	Definition ScheduleDefinition `json:"definition"`
}
type ScheduleRunNowParams struct {
	ScheduleRefParams
	RequestID string `json:"requestId"`
}
type ScheduleInfo struct {
	ScheduleDefinition
	ID          string     `json:"id"`
	SessionID   string     `json:"sessionId"`
	Revision    uint64     `json:"revision"`
	Enabled     bool       `json:"enabled"`
	Deleted     bool       `json:"deleted,omitempty"`
	NextRunAt   *time.Time `json:"nextRunAt,omitempty"`
	PauseReason string     `json:"pauseReason,omitempty"`
	CreatedAt   time.Time  `json:"createdAt"`
	UpdatedAt   time.Time  `json:"updatedAt"`
}
type ScheduleExecutionInfo struct {
	ID               string     `json:"id"`
	ScheduleID       string     `json:"scheduleId"`
	SessionID        string     `json:"sessionId"`
	ScheduleRevision uint64     `json:"scheduleRevision"`
	RunID            string     `json:"runId,omitempty"`
	State            string     `json:"state"`
	Reason           string     `json:"reason,omitempty"`
	ScheduledAt      time.Time  `json:"scheduledAt"`
	StartedAt        *time.Time `json:"startedAt,omitempty"`
	FinishedAt       *time.Time `json:"finishedAt,omitempty"`
}
type ScheduleListResult struct {
	Schedules []ScheduleInfo `json:"schedules"`
}
type ScheduleExecutionsResult struct {
	Executions []ScheduleExecutionInfo `json:"executions"`
}
