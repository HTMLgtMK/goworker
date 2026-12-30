ALTER TABLE workflow_features ADD COLUMN IF NOT EXISTS idempotency_key TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_workflow_features_idempotency
    ON workflow_features(idempotency_key)
    WHERE idempotency_key IS NOT NULL;
