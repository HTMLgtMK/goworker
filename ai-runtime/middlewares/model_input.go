package middlewares

import "github.com/tinguo/goworker/ai-core/core"

type ModelInputPreparer struct {
	memory      *MemoryMiddleware
	compression *CompressionMiddleware
}

func NewModelInputPreparer(memory *MemoryMiddleware, compression *CompressionMiddleware) *ModelInputPreparer {
	return &ModelInputPreparer{memory: memory, compression: compression}
}

func (p *ModelInputPreparer) PrepareModel(ev *core.BeforeModelEvent) core.PreparedModelInput {
	var reference string
	if p.memory != nil {
		// Agent.Run validates the content before emitting lifecycle events.
		text, err := ev.Input.PlainText()
		if err == nil {
			reference = p.memory.SearchOnce(ev.Ctx, text)
		}
	}

	prepared := prepareModelInput(ev.History, ev.InputMsgID, reference)
	if p.compression == nil {
		return prepared
	}
	compacted, ok := p.compression.CompressForRequest(ev.Ctx, prepared.History, estimateRequestTokens(prepared))
	if !ok {
		return prepared
	}
	prepared = prepareModelInput(compacted, ev.InputMsgID, reference)
	p.compression.MarkDoneIfNoRelief(estimateRequestTokens(prepared))
	return prepared
}

func prepareModelInput(history []core.Message, inputMsgID, reference string) core.PreparedModelInput {
	return core.PreparedModelInput{History: history, RequestMessages: projectMemory(history, inputMsgID, reference)}
}

func estimateRequestTokens(prepared core.PreparedModelInput) int {
	if prepared.RequestMessages != nil {
		return core.EstimateTokens(prepared.RequestMessages)
	}
	return core.EstimateTokens(prepared.History)
}

func projectMemory(history []core.Message, inputMsgID, reference string) []core.Message {
	if inputMsgID == "" || reference == "" {
		return nil
	}
	for i, message := range history {
		if message.Role != "user" || message.MsgID != inputMsgID {
			continue
		}
		messages := append([]core.Message(nil), history...)
		messages[i].Content = reference + message.Content
		return messages
	}
	return nil
}
