package agent

import "github.com/tinguo/goworker/ai-core/core"

type inputMessageIDCapture struct {
	id string
}

func (*inputMessageIDCapture) Name() string { return "input_message_id_capture" }

func (c *inputMessageIDCapture) OnBeforeModel(event *core.BeforeModelEvent) *core.MiddlewareResponse {
	if c.id == "" && event != nil {
		c.id = event.InputMsgID
	}
	return nil
}

var _ core.BeforeModel = (*inputMessageIDCapture)(nil)
