package scheduler

import "context"

func (s *Service) recover(ctx context.Context, data snapshot) snapshot {
	// Recover only accepted/ambiguous admissions; never replay a possibly executed tool.
	recovered := data.clone()
	now := s.now().UTC()
	for k, e := range recovered.Executions {
		if e.State != Dispatching && e.State != Accepted {
			continue
		}
		runID, res, err := s.executor.Recover(ctx, e)
		if err != nil || !res.State.Terminal() {
			res = RunResult{Interrupted, "previous admission or result uncertain"}
		}
		if runID != "" {
			e.RunID = runID
		}
		e.finish(now, res.State, res.Reason)
		recovered.Executions[k] = e
	}

	// Also retire legacy exhausted once definitions (even when terminal history
	// was already pruned). Pending/claimed executions still protect the target.
	retireExhaustedOnce(&recovered, now)
	return recovered
}
