CREATE UNIQUE INDEX IF NOT EXISTS idx_orchestration_turns_trigger_event
    ON workflow_orchestration_turns(workflow_id, trigger_event_id)
    WHERE trigger_event_id IS NOT NULL;
