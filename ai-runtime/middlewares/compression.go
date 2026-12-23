package middlewares

import (
	"context"
	"log/slog"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
)

type CompressionMiddleware struct {
	compressor *Compressor
	window     int
	compressAt float64
	done       bool
}

func NewCompressionMiddleware(compressor *Compressor, window int, compressAt float64) *CompressionMiddleware {
	return &CompressionMiddleware{compressor: compressor, window: window, compressAt: compressAt}
}

func (m *CompressionMiddleware) Name() string { return "compress" }

func (m *CompressionMiddleware) OnBeforeModel(ev *core.BeforeModelEvent) *core.MiddlewareResponse {
	compacted, changed := m.CompressForRequest(ev.Ctx, ev.History, core.EstimateTokens(ev.History))
	if changed {
		ev.History = compacted
		m.MarkDoneIfNoRelief(core.EstimateTokens(ev.History))
	}
	return nil
}

func (m *CompressionMiddleware) CompressForRequest(ctx context.Context, history []core.Message, requestTokens int) ([]core.Message, bool) {
	if m.done || m.window <= 0 || m.compressAt <= 0 {
		return history, false
	}
	threshold := int(float64(m.window) * m.compressAt)
	if requestTokens < threshold {
		return history, false
	}

	compressCtx, obs := observe.StartObservation(ctx, observe.Operation{Name: observe.ObserveCompress})
	compacted, err := m.compressor.Compress(compressCtx, history)
	obs.End(core.OutcomeFromError(err))
	if err != nil {
		// 压缩失败不打断会话：原历史继续发，最坏回到溢出 400 的老行为；但别静默
		slog.Warn("compress history failed, sending original", "err", err)
		return history, false
	}
	return compacted, true
}

func (m *CompressionMiddleware) MarkDoneIfNoRelief(requestTokens int) {
	if m.window > 0 && m.compressAt > 0 && requestTokens >= int(float64(m.window)*m.compressAt) {
		m.done = true
	}
}
