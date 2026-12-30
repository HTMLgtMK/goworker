-- Durable action delivery is separate from OrchestrationTurn completion so a
-- daemon crash after persisting a decision cannot lose its actions.
CREATE TABLE IF NOT EXISTS workflow_action_queue (
    action_id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    turn_id TEXT NOT NULL REFERENCES workflow_orchestration_turns(id) ON DELETE CASCADE,
    action_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_workflow_action_queue_claim
    ON workflow_action_queue(status, available_at, lease_until, created_at);
