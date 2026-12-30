-- PostgreSQL schema for durable, multi-process Workflow execution.
-- Apply through the daemon's migration runner; migrations are append-only.

CREATE TABLE IF NOT EXISTS workflow_features (
    id TEXT PRIMARY KEY,
    requester_json JSONB NOT NULL,
    status TEXT NOT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS workflows (
    id TEXT PRIMARY KEY,
    feature_id TEXT NOT NULL REFERENCES workflow_features(id),
    status TEXT NOT NULL,
    current_plan_revision BIGINT NOT NULL DEFAULT 1,
    next_event_sequence BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workflows_feature ON workflows(feature_id, created_at);

CREATE TABLE IF NOT EXISTS workflow_plan_revisions (
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL,
    parent_revision BIGINT NOT NULL,
    plan_json JSONB NOT NULL,
    change_set_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_by_turn_id TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workflow_id, revision)
);

CREATE TABLE IF NOT EXISTS workflow_tasks (
    id TEXT NOT NULL,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    current_execution_id TEXT,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workflow_id, id)
);
CREATE INDEX IF NOT EXISTS idx_workflow_tasks_dispatch ON workflow_tasks(workflow_id, status, updated_at);

CREATE TABLE IF NOT EXISTS workflow_executions (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    status TEXT NOT NULL,
    runtime_id TEXT,
    runtime_handle_json JSONB,
    version BIGINT NOT NULL DEFAULT 1,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    UNIQUE(workflow_id, task_id, sequence),
    FOREIGN KEY (workflow_id, task_id) REFERENCES workflow_tasks(workflow_id, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_one_active_per_task
    ON workflow_executions(workflow_id, task_id)
    WHERE status IN ('created', 'starting', 'start_unknown', 'running', 'suspended');
CREATE INDEX IF NOT EXISTS idx_execution_recovery ON workflow_executions(status, created_at);

CREATE TABLE IF NOT EXISTS workflow_interactions (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    task_id TEXT,
    execution_id TEXT,
    type TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_interactions_pending ON workflow_interactions(workflow_id, status, created_at);

CREATE TABLE IF NOT EXISTS workflow_orchestration_turns (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    trigger_event_id TEXT,
    status TEXT NOT NULL,
    observed_version BIGINT NOT NULL,
    observed_plan_revision BIGINT NOT NULL,
    decision_json JSONB,
    error TEXT,
    payload_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_orchestration_turns_workflow ON workflow_orchestration_turns(workflow_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_orchestration_one_open_turn_per_workflow ON workflow_orchestration_turns(workflow_id) WHERE status IN ('pending','running');

CREATE TABLE IF NOT EXISTS workflow_events (
    id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    payload_json JSONB NOT NULL,
    UNIQUE(workflow_id, sequence)
);
CREATE INDEX IF NOT EXISTS idx_workflow_events_replay ON workflow_events(workflow_id, sequence);

CREATE TABLE IF NOT EXISTS workflow_outbox (
    event_id TEXT PRIMARY KEY REFERENCES workflow_events(id) ON DELETE CASCADE,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    payload_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_workflow_outbox_claim ON workflow_outbox(status, lease_until, created_at);

CREATE TABLE IF NOT EXISTS workflow_idempotency (
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    response_json JSONB,
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    PRIMARY KEY(scope, idempotency_key)
);
