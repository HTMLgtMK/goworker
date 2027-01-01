-- SQLite schema for the durable Workflow store in the single-instance daemon.
-- Timestamps are INTEGER unix milliseconds and JSON payloads are TEXT.
-- This is one consolidated migration because SQLite databases start fresh and
-- do not carry the PostgreSQL migration history.

CREATE TABLE IF NOT EXISTS workflow_features (
    id TEXT PRIMARY KEY,
    requester_json TEXT NOT NULL,
    status TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    idempotency_key TEXT,
    idempotency_hash TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_features_idempotency
    ON workflow_features(idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS workflows (
    id TEXT PRIMARY KEY,
    feature_id TEXT NOT NULL REFERENCES workflow_features(id),
    status TEXT NOT NULL,
    current_plan_revision INTEGER NOT NULL DEFAULT 1,
    next_event_sequence INTEGER NOT NULL DEFAULT 1,
    version INTEGER NOT NULL DEFAULT 1,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workflows_feature ON workflows(feature_id, created_at);

CREATE TABLE IF NOT EXISTS workflow_plan_revisions (
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    parent_revision INTEGER NOT NULL,
    plan_json TEXT NOT NULL,
    change_set_json TEXT NOT NULL DEFAULT '{}',
    created_by_turn_id TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (workflow_id, revision)
);

CREATE TABLE IF NOT EXISTS workflow_tasks (
    id TEXT NOT NULL,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    current_execution_id TEXT,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (workflow_id, id)
);
CREATE INDEX IF NOT EXISTS idx_workflow_tasks_dispatch ON workflow_tasks(workflow_id, status, updated_at);

CREATE TABLE IF NOT EXISTS workflow_executions (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    status TEXT NOT NULL,
    runtime_id TEXT,
    runtime_handle_json TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    finished_at INTEGER,
    recovery_lease_owner TEXT,
    recovery_lease_until INTEGER,
    recovery_next_at INTEGER,
    UNIQUE(workflow_id, task_id, sequence),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_tasks(workflow_id, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_one_active_per_task
    ON workflow_executions(workflow_id, task_id)
    WHERE status IN ('created', 'starting', 'start_unknown', 'running', 'suspended');
CREATE INDEX IF NOT EXISTS idx_execution_recovery ON workflow_executions(status, created_at);
CREATE INDEX IF NOT EXISTS idx_execution_recovery_lease
    ON workflow_executions(recovery_lease_until, created_at)
    WHERE status IN ('created','starting','start_unknown','running','suspended');
CREATE INDEX IF NOT EXISTS idx_execution_recovery_due
    ON workflow_executions(recovery_next_at, created_at)
    WHERE status IN ('created','starting','start_unknown','running','suspended');

CREATE TABLE IF NOT EXISTS workflow_interactions (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    task_id TEXT,
    execution_id TEXT,
    type TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    resolved_at INTEGER,
    idempotency_key TEXT
);
CREATE INDEX IF NOT EXISTS idx_interactions_pending ON workflow_interactions(workflow_id, status, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_interactions_idempotency
    ON workflow_interactions(workflow_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS workflow_orchestration_turns (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    trigger_event_id TEXT,
    status TEXT NOT NULL,
    observed_version INTEGER NOT NULL,
    observed_plan_revision INTEGER NOT NULL,
    decision_json TEXT,
    error TEXT,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    lease_owner TEXT,
    lease_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_orchestration_turns_workflow ON workflow_orchestration_turns(workflow_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_orchestration_one_open_turn_per_workflow
    ON workflow_orchestration_turns(workflow_id) WHERE status IN ('pending','running');
CREATE UNIQUE INDEX IF NOT EXISTS idx_orchestration_turns_trigger_event
    ON workflow_orchestration_turns(workflow_id, trigger_event_id)
    WHERE trigger_event_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS workflow_events (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    sequence INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    UNIQUE(workflow_id, sequence)
);
CREATE INDEX IF NOT EXISTS idx_workflow_events_replay ON workflow_events(workflow_id, sequence);

CREATE TABLE IF NOT EXISTS workflow_outbox (
    event_id TEXT PRIMARY KEY REFERENCES workflow_events(id) ON DELETE CASCADE,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    sequence INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    available_at INTEGER NOT NULL,
    lease_owner TEXT,
    lease_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    published_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_workflow_outbox_claim ON workflow_outbox(status, lease_until, created_at);

CREATE TABLE IF NOT EXISTS workflow_idempotency (
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    response_json TEXT,
    lease_owner TEXT,
    lease_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    expires_at INTEGER,
    PRIMARY KEY(scope, idempotency_key)
);

-- Durable action delivery is separate from OrchestrationTurn completion so a
-- daemon crash after persisting a decision cannot lose its actions.
CREATE TABLE IF NOT EXISTS workflow_action_queue (
    action_id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    turn_id TEXT NOT NULL REFERENCES workflow_orchestration_turns(id) ON DELETE CASCADE,
    action_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    available_at INTEGER NOT NULL,
    lease_owner TEXT,
    lease_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    completed_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_workflow_action_queue_claim
    ON workflow_action_queue(status, available_at, lease_until, created_at);

-- Deduplicates at-least-once Runtime callbacks at the durable state boundary.
CREATE TABLE IF NOT EXISTS workflow_runtime_event_receipts (
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    execution_id TEXT NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
    runtime_event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    received_at INTEGER NOT NULL,
    PRIMARY KEY(workflow_id, execution_id, runtime_event_id)
);
