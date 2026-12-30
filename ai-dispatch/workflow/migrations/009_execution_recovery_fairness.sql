-- Delay the next inspection after a claim so fixed-size recovery batches make progress.
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS recovery_next_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_execution_recovery_due
    ON workflow_executions(recovery_next_at, created_at)
    WHERE status IN ('created','starting','start_unknown','running','suspended');
