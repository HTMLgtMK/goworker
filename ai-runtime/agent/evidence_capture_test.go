package agent

import (
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

func TestInputMessageIDCapturePinsFirstAdmittedInput(t *testing.T) {
	capture := &inputMessageIDCapture{}
	capture.OnBeforeModel(&core.BeforeModelEvent{InputMsgID: "input-first"})
	capture.OnBeforeModel(&core.BeforeModelEvent{InputMsgID: "input-later"})
	if capture.id != "input-first" {
		t.Fatalf("captured input ID = %q, want first input %q", capture.id, "input-first")
	}
}
