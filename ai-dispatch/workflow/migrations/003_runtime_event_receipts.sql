-- Deduplicates at-least-once Runtime callbacks at the durable state boundary.
CREATE TABLE IF NOT EXISTS workflow_runtime_event_receipts (
    workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    execution_id TEXT NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
    runtime_event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY(workflow_id, execution_id, runtime_event_id)
);
