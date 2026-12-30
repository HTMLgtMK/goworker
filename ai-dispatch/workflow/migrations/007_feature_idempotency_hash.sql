ALTER TABLE workflow_features ADD COLUMN IF NOT EXISTS idempotency_hash TEXT;
