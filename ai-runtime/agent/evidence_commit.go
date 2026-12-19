package agent

import (
	"context"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
)

func (s *Session) commitRunMessages(ctx context.Context, msgs []core.Message, inputMsgID string, grant memory.RunGrant) error {
	if committer := s.deps.EvidenceCommitter; committer != nil {
		_, eligible, err := committer.CommitAdmittedInput(msgs, inputMsgID, grant)
		if err != nil {
			return err
		}
		if eligible && s.deps.EvidenceSignals != nil {
			if identity, ok := RunIdentityFromContext(ctx); ok {
				select {
				case s.deps.EvidenceSignals <- memory.EvidenceSignal{SessionID: identity.SessionID}:
				default:
				}
			}
		}
		return nil
	}
	_, err := s.deps.Store.Commit(msgs)
	return err
}
