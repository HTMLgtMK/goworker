// Package scheduler owns durable schedule definitions and execution admission.
// It has no ACP, Agent, or provider dependencies.
package scheduler

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/robfig/cron/v3"
)

var (
	ErrNotFound    = errors.New("scheduler: schedule not found")
	ErrConflict    = errors.New("scheduler: revision conflict")
	ErrUnavailable = errors.New("scheduler: unavailable")
	// ErrBusy means the executor has definitely not accepted a Run.
	ErrBusy = errors.New("scheduler: run admission busy")
	// ErrRejected is a definitive non-retryable admission failure.
	ErrRejected = errors.New("scheduler: run admission rejected")
	// ErrTargetUnavailable means the session cannot be executed (deleted, archived,
	// or workspace no longer writable). The schedule must be paused.
	ErrTargetUnavailable = errors.New("scheduler: target session unavailable")
)

type Trigger struct {
	Type       string    `json:"type"`
	At         time.Time `json:"at,omitzero"`
	Expression string    `json:"expression,omitempty"`
	Timezone   string    `json:"timezone,omitempty"`
}

type Definition struct {
	Name                 string  `json:"name"`
	SessionID            string  `json:"session_id"`
	Prompt               string  `json:"prompt"`
	Trigger              Trigger `json:"trigger"`
	GraceSeconds         int     `json:"grace_seconds,omitempty"`
	TimeoutSeconds       int     `json:"timeout_seconds,omitempty"`
	HostDefaultsDisabled bool    `json:"host_defaults_disabled,omitempty"`
	MisfirePolicy        string  `json:"misfire_policy,omitempty"`
	OverlapPolicy        string  `json:"overlap_policy,omitempty"`
}

type Schedule struct {
	Definition
	ID          string    `json:"id"`
	Revision    uint64    `json:"revision"`
	Enabled     bool      `json:"enabled"`
	Deleted     bool      `json:"deleted,omitempty"`
	NextRunAt   time.Time `json:"next_run_at,omitzero"`
	PauseReason string    `json:"pause_reason,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type State string

const (
	Pending     State = "pending"
	Dispatching State = "dispatching"
	Accepted    State = "accepted"
	Completed   State = "completed"
	Failed      State = "failed"
	Cancelled   State = "cancelled"
	Skipped     State = "skipped"
	Interrupted State = "interrupted"
)

func (s State) Terminal() bool {
	switch s {
	case Completed, Failed, Cancelled, Skipped, Interrupted:
		return true
	}
	return false
}

type Execution struct {
	ID               string `json:"id"`
	ScheduleID       string `json:"schedule_id"`
	ScheduleRevision uint64 `json:"schedule_revision"`
	SessionID        string `json:"session_id"`
	// Prompt is private execution input, not a second copy of session history.
	Prompt               string    `json:"prompt,omitempty"`
	ManualRequestID      string    `json:"manual_request_id,omitempty"`
	ScheduledAt          time.Time `json:"scheduled_at"`
	Deadline             time.Time `json:"deadline"`
	TimeoutSeconds       int       `json:"timeout_seconds"`
	RetryAt              time.Time `json:"retry_at,omitempty"`
	RunID                string    `json:"run_id,omitempty"`
	State                State     `json:"state"`
	Reason               string    `json:"reason,omitempty"`
	StartedAt            time.Time `json:"started_at,omitempty"`
	FinishedAt           time.Time `json:"finished_at,omitempty"`
	HostDefaultsDisabled bool      `json:"host_defaults_disabled,omitempty"`
}

type RunResult struct {
	State  State
	Reason string
}
type RunHandle interface {
	ID() string
	Wait(context.Context) (RunResult, error)
	Cancel() error
	// Release drops the host retention reference; an active Run remains manager-owned.
	Release()
}
type RunExecutor interface {
	ValidateSession(context.Context, string) error
	// The executor enforces Deadline before execution and TimeoutSeconds after start.
	// Submit must never return ErrBusy after accepting an execution. Any uncertain
	// acceptance must return an ordinary error so it is not retried.
	Submit(context.Context, Execution) (RunHandle, error)
	// Recover is read-only with respect to external effects; an unprovable result
	// must be interrupted rather than retried. Called before admitting new work.
	Recover(context.Context, Execution) (string, RunResult, error)
}

const maxSchedules = 256
const maxExecutions = 4096

var parser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

func (d Definition) normalized(now time.Time) (Definition, error) {
	d.Name = strings.TrimSpace(d.Name)
	d.SessionID = strings.TrimSpace(d.SessionID)
	d.Prompt = strings.TrimSpace(d.Prompt)
	if d.Name == "" || len(d.Name) > 256 || d.SessionID == "" || len(d.SessionID) > 256 || d.Prompt == "" || len(d.Prompt) > 32768 {
		return d, errors.New("scheduler: invalid name, session_id or prompt")
	}
	if d.OverlapPolicy == "" {
		d.OverlapPolicy = "skip"
	}
	if d.OverlapPolicy != "skip" {
		return d, errors.New("scheduler: unsupported overlap policy")
	}
	if d.MisfirePolicy == "" {
		if d.Trigger.Type == "once" {
			d.MisfirePolicy = "fire_once"
		} else {
			d.MisfirePolicy = "skip"
		}
	}
	if d.MisfirePolicy != "skip" && d.MisfirePolicy != "fire_once" {
		return d, errors.New("scheduler: unsupported misfire policy")
	}
	switch d.Trigger.Type {
	case "once":
		if d.Trigger.At.IsZero() {
			return d, fmt.Errorf("scheduler: once requires trigger.at in RFC3339 with a UTC offset; current time is %s", now.Format(time.RFC3339))
		}
		if d.Trigger.Expression != "" {
			return d, errors.New("scheduler: once must not include trigger.expression")
		}
		// An explicit RFC3339 offset determines the absolute instant. Accept a
		// valid descriptive IANA zone from clients/models, but never reinterpret
		// the instant or persist redundant timezone data for a once trigger.
		if d.Trigger.Timezone != "" {
			if _, err := time.LoadLocation(d.Trigger.Timezone); err != nil || d.Trigger.Timezone == "Local" {
				return d, errors.New("scheduler: invalid trigger.timezone; use an IANA timezone or omit it for once")
			}
		}
		if !d.Trigger.At.After(now) {
			return d, fmt.Errorf("scheduler: trigger.at must be in the future (at=%s, now=%s)", d.Trigger.At.Format(time.RFC3339), now.Format(time.RFC3339))
		}
		d.Trigger.At = d.Trigger.At.UTC()
		d.Trigger.Timezone = ""
		if d.GraceSeconds == 0 {
			d.GraceSeconds = 300
		}
	case "cron":
		if !d.Trigger.At.IsZero() {
			return d, errors.New("scheduler: cron must not include trigger.at")
		}
		if len(strings.Fields(d.Trigger.Expression)) != 5 {
			return d, errors.New("scheduler: cron requires a five-field trigger.expression (minute hour day-of-month month day-of-week)")
		}
		if d.Trigger.Timezone == "" || d.Trigger.Timezone == "Local" || strings.ContainsAny(d.Trigger.Timezone, " \t\n") {
			return d, errors.New("scheduler: cron requires an explicit IANA trigger.timezone")
		}
		if _, err := d.Trigger.next(now); err != nil {
			return d, err
		}
		if d.GraceSeconds == 0 {
			d.GraceSeconds = 60
		}
	default:
		return d, errors.New("scheduler: unsupported trigger type")
	}
	if d.TimeoutSeconds == 0 {
		d.TimeoutSeconds = 300
	}
	if d.GraceSeconds < 1 || d.GraceSeconds > 86400 || d.TimeoutSeconds < 1 || d.TimeoutSeconds > 3600 {
		return d, errors.New("scheduler: invalid grace or timeout")
	}
	return d, nil
}

func (t Trigger) next(after time.Time) (time.Time, error) {
	switch t.Type {
	case "once":
		if t.At.After(after) {
			return t.At.UTC(), nil
		}
		return time.Time{}, nil
	case "cron":
		loc, err := time.LoadLocation(t.Timezone)
		if err != nil || t.Timezone == "" || t.Timezone == "Local" {
			return time.Time{}, errors.New("scheduler: invalid IANA timezone")
		}
		s, err := parser.Parse("CRON_TZ=" + loc.String() + " " + t.Expression)
		if err != nil {
			return time.Time{}, fmt.Errorf("scheduler: invalid cron: %w", err)
		}
		next := s.Next(after.In(loc))
		if next.IsZero() {
			return time.Time{}, errors.New("scheduler: cron has no future occurrence")
		}
		return next.UTC(), nil
	default:
		return time.Time{}, errors.New("scheduler: unsupported trigger type")
	}
}

func id(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%s_%x", prefix, b[:])
}

// Use a stable occurrence identity across retries and process restarts. The
// schedule cursor is authoritative even after bounded terminal history pruning.
func occurrenceID(scheduleID string, at time.Time, requestID string) string {
	key := scheduleID + "\x00time\x00" + at.UTC().Format(time.RFC3339Nano)
	if requestID != "" {
		key = scheduleID + "\x00manual\x00" + requestID
	}
	digest := sha256.Sum256([]byte(key))
	return fmt.Sprintf("execution_%x", digest[:16])
}
