package memory

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrInvalid          = errors.New("memory: invalid value")
	ErrUnsupportedScope = errors.New("memory: unsupported scope")
	ErrOwnerMismatch    = errors.New("memory: owner mismatch")
	ErrUnauthorized     = errors.New("memory: unauthorized")
	ErrNotFound         = errors.New("memory: not found")
	ErrConflict         = errors.New("memory: revision conflict")
	ErrClosed           = errors.New("memory: service closed")
	ErrUnavailable      = errors.New("memory: management store is unavailable")
	ErrQueueFull        = errors.New("memory: job queue is full")
)

type OwnerID string

func (id OwnerID) Validate() error {
	if strings.TrimSpace(string(id)) == "" {
		return fmt.Errorf("owner ID is required: %w", ErrInvalid)
	}
	return nil
}

type ItemID string

type Revision uint64

type ScopeKind string

const (
	ScopeGlobal    ScopeKind = "global"
	ScopeSession   ScopeKind = "session"
	ScopeProject   ScopeKind = "project"
	ScopeWorkspace ScopeKind = "workspace"
)

type Scope struct {
	Kind ScopeKind `json:"kind"`
	ID   string    `json:"id,omitempty"`
}

func (s Scope) Validate() error {
	switch s.Kind {
	case ScopeGlobal:
		if s.ID != "" {
			return fmt.Errorf("global scope must not have an ID: %w", ErrInvalid)
		}
		return nil
	case ScopeSession:
		if strings.TrimSpace(s.ID) == "" {
			return fmt.Errorf("session scope requires an ID: %w", ErrInvalid)
		}
		return nil
	case ScopeProject, ScopeWorkspace:
		return fmt.Errorf("scope kind %q: %w", s.Kind, ErrUnsupportedScope)
	default:
		return fmt.Errorf("scope kind %q: %w", s.Kind, ErrUnsupportedScope)
	}
}

type Category string

const (
	CategoryProfile    Category = "profile"
	CategoryPreference Category = "preference"
	CategoryKnowledge  Category = "knowledge"
	CategoryExperience Category = "experience"
	CategoryTask       Category = "task"
	CategoryLegacy     Category = "legacy"
)

func (c Category) Validate() error {
	switch c {
	case CategoryProfile, CategoryPreference, CategoryKnowledge, CategoryExperience, CategoryTask, CategoryLegacy:
		return nil
	default:
		return fmt.Errorf("category %q: %w", c, ErrInvalid)
	}
}

type ActorKind string

const (
	ActorOperator ActorKind = "operator"
	ActorRun      ActorKind = "run"
	ActorModel    ActorKind = "model"
	ActorHost     ActorKind = "host"
)

// Actor identifies a host-authenticated principal for audit; it grants no authority.
type Actor struct {
	Kind ActorKind `json:"kind"`
	ID   string    `json:"id"`
}

func (a Actor) Validate() error {
	if strings.TrimSpace(a.ID) == "" {
		return fmt.Errorf("actor ID is required: %w", ErrInvalid)
	}
	switch a.Kind {
	case ActorOperator, ActorRun, ActorModel, ActorHost:
		return nil
	default:
		return fmt.Errorf("actor kind %q: %w", a.Kind, ErrInvalid)
	}
}

type ItemStatus string

const (
	ItemActive     ItemStatus = "active"
	ItemDisputed   ItemStatus = "disputed"
	ItemSuperseded ItemStatus = "superseded"
	ItemArchived   ItemStatus = "archived"
)

type EvidenceRef struct {
	Owner       OwnerID   `json:"owner_id"`
	SessionID   string    `json:"session_id"`
	Incarnation string    `json:"incarnation"`
	MessageID   string    `json:"message_id"`
	HeadOffset  int64     `json:"head_offset"`
	PublishedAt time.Time `json:"published_at"`
}

type JobKind string

type JobStatus string

const (
	JobExtract       JobKind = "extract"
	JobConsolidate   JobKind = "consolidate"
	JobManualTrigger JobKind = "manual_trigger"
)

const (
	JobQueued    JobStatus = "queued"
	JobRunning   JobStatus = "running"
	JobRetryWait JobStatus = "retry_wait"
	JobSucceeded JobStatus = "succeeded"
	JobFailed    JobStatus = "failed"
	JobCancelled JobStatus = "cancelled"
)

type Job struct {
	ID          string    `json:"id"`
	Kind        JobKind   `json:"kind"`
	Status      JobStatus `json:"status"`
	Attempts    int       `json:"attempts"`
	RetryAt     time.Time `json:"retry_at,omitempty"`
	UsageTokens int       `json:"usage_tokens"`
	ReasonCode  string    `json:"reason_code,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type JobTriggerInput struct {
	Kind      JobKind `json:"kind"`
	SessionID string  `json:"session_id,omitempty"`
	BatchID   string  `json:"batch_id,omitempty"`
}

type JobQuery struct {
	Kind    JobKind   `json:"kind,omitempty"`
	Status  JobStatus `json:"status,omitempty"`
	AfterID string    `json:"after_id,omitempty"`
	Limit   int       `json:"limit,omitempty"`
}

type Stats struct {
	CategoryCounts map[Category]int `json:"category_counts"`
	Backlog        int              `json:"backlog"`
	OpenConflicts  int              `json:"open_conflicts"`
	FailedJobs     int              `json:"failed_jobs"`
	UsageTokens    int              `json:"usage_tokens"`
	OldestBacklog  *time.Time       `json:"oldest_backlog,omitempty"`
}

type ConflictStatus string

const (
	ConflictOpen      ConflictStatus = "open"
	ConflictResolved  ConflictStatus = "resolved"
	ConflictDismissed ConflictStatus = "dismissed"
)

type ConflictResolution string

const (
	ConflictKeepExisting    ConflictResolution = "KEEP_EXISTING"
	ConflictAcceptCandidate ConflictResolution = "ACCEPT_CANDIDATE"
	ConflictMerge           ConflictResolution = "MERGE"
	ConflictDismiss         ConflictResolution = "DISMISS"
)

type Conflict struct {
	ID                     string             `json:"id"`
	CandidateID            string             `json:"candidate_id"`
	TargetID               ItemID             `json:"target_id,omitempty"`
	ExpectedTargetRevision Revision           `json:"expected_target_revision,omitempty"`
	SourceRefs             []EvidenceRef      `json:"source_refs,omitempty"`
	ReasonCode             string             `json:"reason_code"`
	Status                 ConflictStatus     `json:"status"`
	Resolution             ConflictResolution `json:"resolution,omitempty"`
	Revision               Revision           `json:"revision"`
	CreatedAt              time.Time          `json:"created_at"`
	UpdatedAt              time.Time          `json:"updated_at"`
}

type ConflictQuery struct {
	Status  ConflictStatus `json:"status,omitempty"`
	AfterID string         `json:"after_id,omitempty"`
	Limit   int            `json:"limit,omitempty"`
}

type ResolveConflictInput struct {
	ConflictID               string             `json:"conflict_id"`
	ExpectedConflictRevision Revision           `json:"expected_conflict_revision"`
	ExpectedTargetRevision   Revision           `json:"expected_target_revision,omitempty"`
	Resolution               ConflictResolution `json:"resolution"`
	Input                    *ManualInput       `json:"input,omitempty"`
}

type RevisionQuery struct {
	After Revision `json:"after,omitempty"`
	Limit int      `json:"limit,omitempty"`
}

type RevisionPage struct {
	Items      []Item
	NextCursor string
}

type Item struct {
	Owner      OwnerID         `json:"owner_id"`
	ID         ItemID          `json:"item_id"`
	Key        string          `json:"key,omitempty"`
	Category   Category        `json:"category"`
	Scope      Scope           `json:"scope"`
	Content    string          `json:"content,omitempty"`
	Value      json.RawMessage `json:"value,omitempty"`
	Tags       []string        `json:"tags,omitempty"`
	Status     ItemStatus      `json:"status"`
	Locked     bool            `json:"locked"`
	Revision   Revision        `json:"revision"`
	Evidence   []EvidenceRef   `json:"evidence,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
	ValidUntil *time.Time      `json:"valid_until,omitempty"`
}

type SearchQuery struct {
	Text           string     `json:"text"`
	Scope          Scope      `json:"scope"`
	Categories     []Category `json:"categories,omitempty"`
	Limit          int        `json:"limit,omitempty"`
	IncludeHistory bool       `json:"include_history,omitempty"`
}

type RunSearchResult struct {
	Item  Item
	Score float64
}

type ManualInput struct {
	Key      string          `json:"key,omitempty"`
	Category Category        `json:"category"`
	Scope    Scope           `json:"scope"`
	Content  string          `json:"content,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
	Tags     []string        `json:"tags,omitempty"`
}

type UpdateInput struct {
	ItemID           ItemID   `json:"item_id"`
	ExpectedRevision Revision `json:"expected_revision"`
	ManualInput
}

type EvidenceSignal struct {
	SessionID string `json:"session_id"`
}

type ConsolidationAuthority string

const (
	ConsolidationStatement  ConsolidationAuthority = "statement"
	ConsolidationCorrection ConsolidationAuthority = "correction"
	ConsolidationTaskEvent  ConsolidationAuthority = "task_event"
	ConsolidationUnverified ConsolidationAuthority = "unverified"
)

type ConsolidationCandidate struct {
	ID        string                 `json:"id"`
	Kind      string                 `json:"kind"`
	Field     string                 `json:"field"`
	Value     string                 `json:"value"`
	Authority ConsolidationAuthority `json:"authority"`
	TaskID    ItemID                 `json:"task_id,omitempty"`
}

type ConsolidationBatch struct {
	Scope           Scope                    `json:"scope"`
	MaxOutputTokens int                      `json:"max_output_tokens"`
	Candidates      []ConsolidationCandidate `json:"candidates"`
}

type ConsolidationOperation string

const (
	ConsolidationCreate        ConsolidationOperation = "CREATE"
	ConsolidationNoop          ConsolidationOperation = "NOOP"
	ConsolidationMerge         ConsolidationOperation = "MERGE"
	ConsolidationUpdate        ConsolidationOperation = "UPDATE"
	ConsolidationSupersede     ConsolidationOperation = "SUPERSEDE"
	ConsolidationDeferConflict ConsolidationOperation = "DEFER_CONFLICT"
	ConsolidationInvalid       ConsolidationOperation = "INVALID"
)

type ConsolidationProposal struct {
	CandidateID      ItemID
	Kind             ConsolidationOperation
	TargetID         ItemID
	ExpectedRevision Revision
	Category         Category
	Key              string
	Scope            Scope
	Value            json.RawMessage
	ReasonCode       string
}

type ConsolidationTarget struct {
	ItemID   ItemID
	Revision Revision
}

type ConsolidationResult struct {
	Operations []ConsolidationProposal
	Context    []ConsolidationTarget
}
