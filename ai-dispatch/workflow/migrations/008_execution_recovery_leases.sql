ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS recovery_lease_owner TEXT;
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS recovery_lease_until TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_execution_recovery_lease
    ON workflow_executions(recovery_lease_until, created_at)
    WHERE status IN ('created','starting','start_unknown','running','suspended');
