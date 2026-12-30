ALTER TABLE workflow_interactions ADD COLUMN IF NOT EXISTS idempotency_key TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_interactions_idempotency
    ON workflow_interactions(workflow_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
