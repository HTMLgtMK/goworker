package stdin

import (
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// replayHistory displays durable messages as finalized blocks, not simulated
// streaming deltas. The normal live renderer takes over only after this snapshot.
func (f *StdinFrontend) replayHistory(history []core.Message) {
	f.withTerminal(func() {
		f.stream.finish()
		for _, msg := range history {
			switch msg.Role {
			case "user":
				f.renderInput(msg.InputMetadata, msg.Content)
			case "assistant":
				if strings.TrimSpace(msg.Thinking.Text) != "" {
					f.writeRaw("\n" + finalMessage(model.KindThinking, terminalText(msg.Thinking.Text), f.Width()) + "\n")
				}
				for _, tc := range msg.ToolCalls {
					f.writeToolCall(terminalText(tc.Function.Name + "(" + tc.Function.Arguments + ")"))
				}
				if strings.TrimSpace(msg.Content) != "" {
					f.writeRaw("\n" + finalMessage(model.KindText, terminalText(msg.Content), f.Width()) + "\n")
				}
			case "tool":
				f.writeToolResult(terminalText(msg.Content))
			}
		}
	})
}

// renderInput is the shared provenance-aware input display for replay and live.
func (f *StdinFrontend) renderInput(metadata *core.InputMetadata, text string) {
	if metadata != nil && metadata.Source == "scheduled" {
		f.writeRaw("\n⏰ Cron · " + terminalText(metadata.SourceID) + "\n")
	}
	if text != "" {
		f.writeRaw(block(blockMarker{glyph: "> ", indent: 2}, terminalText(text)) + "\n")
	}
}
