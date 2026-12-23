package telemetry

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Runtime owns an explicit provider pair, not process-global OTel state.
type Runtime struct {
	traces   *sdktrace.TracerProvider
	metrics  *sdkmetric.MeterProvider
	observer *observer
	once     sync.Once
	closeErr error
}

func New(ctx context.Context, cfg Config) (*Runtime, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	cfg, ratio, interval, err := cfg.settings()
	if err != nil {
		return nil, err
	}
	// Bounded queues and exporter timeouts; no synchronous export in a span End.
	te, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(strings.TrimRight(cfg.Endpoint, "/")+"/v1/traces"), otlptracehttp.WithTimeout(5*time.Second))
	if err != nil {
		return nil, err
	}
	me, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(strings.TrimRight(cfg.Endpoint, "/")+"/v1/metrics"), otlpmetrichttp.WithTimeout(5*time.Second))
	if err != nil {
		_ = te.Shutdown(ctx)
		return nil, err
	}
	res := resource.NewSchemaless(attribute.String("service.name", cfg.ServiceName), attribute.String("service.instance.id", core.NewMsgID()), attribute.String("goworker.platform", cfg.Platform))
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))), sdktrace.WithBatcher(te, sdktrace.WithMaxQueueSize(2048), sdktrace.WithMaxExportBatchSize(512), sdktrace.WithExportTimeout(5*time.Second)))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithCardinalityLimit(2000), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me, sdkmetric.WithInterval(interval), sdkmetric.WithTimeout(5*time.Second))))
	o, err := newObserver(tp.Tracer("goworker"), mp.Meter("goworker"), cfg.Platform)
	if err != nil {
		_ = tp.Shutdown(ctx)
		_ = mp.Shutdown(ctx)
		return nil, err
	}
	return &Runtime{traces: tp, metrics: mp, observer: o}, nil
}

func (r *Runtime) Observer() observe.Observer {
	if r == nil {
		return nil
	}
	return r.observer
}

func (r *Runtime) Shutdown(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.once.Do(func() { r.closeErr = errors.Join(r.traces.Shutdown(ctx), r.metrics.Shutdown(ctx)) })
	return r.closeErr
}

type observer struct {
	tracer                                                 trace.Tracer
	platform                                               attribute.KeyValue
	durations                                              map[string]metric.Float64Histogram
	firstChunk, firstModelText, firstRunText, firstACPText metric.Float64Histogram
	tokens                                                 metric.Int64Histogram
	modelCalls, toolCalls                                  metric.Int64Histogram
}

var durationNames = map[string]string{
	observe.ObserveACP: "goworker.acp.prompt.duration", observe.ObserveRun: "goworker.run.duration", observe.ObserveQueue: "goworker.run.queue.duration",
	observe.ObservePrepare: "goworker.run.prepare.duration", observe.ObserveInput: "goworker.model.input.prepare.duration",
	observe.ObserveMemory: "goworker.memory.retrieve.duration", observe.ObserveCompress: "goworker.context.compress.duration",
	observe.ObserveInference: "gen_ai.client.inference.duration", observe.ObserveTool: "goworker.tool.call.duration",
	observe.ObserveApproval: "goworker.tool.approval.duration", observe.ObserveExecute: "goworker.tool.execute.duration",
	observe.ObservePersist: "goworker.session.persist.duration", observe.ObserveDeviceWait: "goworker.device.wait.duration", observe.ObserveDeviceRPC: "goworker.device.rpc.duration",
}

func newObserver(tracer trace.Tracer, meter metric.Meter, platform string) (*observer, error) {
	o := &observer{tracer: tracer, platform: attribute.String("platform", platform), durations: make(map[string]metric.Float64Histogram)}
	buckets := []float64{.005, .01, .025, .05, .1, .2, .3, .5, .75, 1, 1.5, 2, 3, 5, 10, 30, 60, 120}
	h := func(name string) (metric.Float64Histogram, error) {
		return meter.Float64Histogram(name, metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(buckets...))
	}
	for kind, name := range durationNames {
		v, err := h(name)
		if err != nil {
			return nil, err
		}
		o.durations[kind] = v
	}
	var err error
	if o.firstChunk, err = h("gen_ai.client.inference.time_to_first_chunk"); err != nil {
		return nil, err
	}
	if o.firstModelText, err = h("goworker.llm.first_text.duration"); err != nil {
		return nil, err
	}
	if o.firstRunText, err = h("goworker.run.first_text.duration"); err != nil {
		return nil, err
	}
	if o.firstACPText, err = h("goworker.acp.first_text.duration"); err != nil {
		return nil, err
	}
	if o.tokens, err = meter.Int64Histogram("gen_ai.client.token.usage", metric.WithUnit("{token}")); err != nil {
		return nil, err
	}
	if o.modelCalls, err = meter.Int64Histogram("goworker.run.model.rounds", metric.WithUnit("1")); err != nil {
		return nil, err
	}
	if o.toolCalls, err = meter.Int64Histogram("goworker.run.tool.calls", metric.WithUnit("1")); err != nil {
		return nil, err
	}
	return o, nil
}

func safeLabel(s string) string {
	if len(s) > 128 {
		return "other"
	}
	return s
}

func (o *observer) Start(ctx context.Context, op observe.Operation) (context.Context, observe.Observation) {
	h, ok := o.durations[op.Name]
	if !ok {
		return ctx, discarded{}
	}
	attrs := []attribute.KeyValue{o.platform}
	add := func(k, v string) {
		if v != "" {
			attrs = append(attrs, attribute.String(k, safeLabel(v)))
		}
	}
	add("gen_ai.provider.name", op.ProviderType)
	add("goworker.provider", op.Provider)
	if op.Name == observe.ObserveInference {
		add("gen_ai.operation.name", "chat")
	}
	add("gen_ai.request.model", op.Model)
	add("purpose", op.Purpose)
	add("mode", op.Mode)
	add("gen_ai.tool.name", op.Tool)
	add("tool.type", op.ToolType)
	// Trace-only correlation, never exported as metric labels.
	traceAttrs := append([]attribute.KeyValue(nil), attrs...)
	for _, id := range []struct{ k, v string }{{"goworker.session.id", op.SessionID}, {"goworker.run.id", op.RunID}, {"goworker.tool.call.id", op.CallID}} {
		if id.v != "" {
			traceAttrs = append(traceAttrs, attribute.String(id.k, safeLabel(id.v)))
		}
	}
	kind := trace.SpanKindInternal
	if op.Name == observe.ObserveInference {
		kind = trace.SpanKindClient
	}
	ctx, span := o.tracer.Start(ctx, op.Name, trace.WithAttributes(traceAttrs...), trace.WithSpanKind(kind))
	return ctx, &observation{o: o, ctx: ctx, span: span, kind: op.Name, duration: h, attrs: attrs, start: time.Now()}
}

type discarded struct{}

func (discarded) End(string)            {}
func (discarded) Mark(string)           {}
func (discarded) Usage(*core.UsageInfo) {}
func (discarded) Count(string, int64)   {}

type observation struct {
	o        *observer
	ctx      context.Context
	span     trace.Span
	kind     string
	duration metric.Float64Histogram
	attrs    []attribute.KeyValue
	start    time.Time
	mu       sync.Mutex
	ended    bool
	marked   uint8
}

func (s *observation) End(outcome string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	s.ended = true
	switch outcome {
	case core.OutcomeSuccess, core.OutcomeError, core.OutcomeCancelled, core.OutcomeTimeout, core.OutcomeDenied, core.OutcomeInvalid:
	default:
		outcome = core.OutcomeError
	}
	a := attribute.String("outcome", outcome)
	s.span.SetAttributes(a)
	if outcome == core.OutcomeError || outcome == core.OutcomeTimeout || outcome == core.OutcomeInvalid {
		s.span.SetStatus(codes.Error, outcome)
	}
	s.duration.Record(s.ctx, time.Since(s.start).Seconds(), metric.WithAttributes(append(append([]attribute.KeyValue(nil), s.attrs...), a)...))
	s.span.End()
}
func (s *observation) Mark(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	var bit uint8
	var h metric.Float64Histogram
	switch name {
	case observe.FirstChunk:
		if s.kind != observe.ObserveInference {
			return
		}
		bit = 1
		h = s.o.firstChunk
	case observe.FirstText:
		bit = 2
		switch s.kind {
		case observe.ObserveInference:
			h = s.o.firstModelText
		case observe.ObserveRun:
			h = s.o.firstRunText
		case observe.ObserveACP:
			h = s.o.firstACPText
		default:
			return
		}
	default:
		return
	}
	if s.marked&bit != 0 {
		return
	}
	s.marked |= bit
	s.span.AddEvent(name)
	h.Record(s.ctx, time.Since(s.start).Seconds(), metric.WithAttributes(s.attrs...))
}
func (s *observation) Usage(u *core.UsageInfo) {
	if u == nil || s.kind != observe.ObserveInference {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	for _, v := range []struct {
		kind  string
		value int
	}{{"input", u.PromptTokens}, {"output", u.CompletionTokens}} {
		if v.value < 0 {
			continue
		}
		s.o.tokens.Record(s.ctx, int64(v.value), metric.WithAttributes(append(append([]attribute.KeyValue(nil), s.attrs...), attribute.String("gen_ai.token.type", v.kind))...))
	}
	s.span.SetAttributes(attribute.Int("gen_ai.usage.input_tokens", u.PromptTokens), attribute.Int("gen_ai.usage.output_tokens", u.CompletionTokens))
}
func (s *observation) Count(name string, value int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || s.kind != observe.ObserveRun {
		return
	}
	switch strings.TrimSpace(name) {
	case "model.rounds":
		s.o.modelCalls.Record(s.ctx, value, metric.WithAttributes(s.attrs...))
	case "tool.calls":
		s.o.toolCalls.Record(s.ctx, value, metric.WithAttributes(s.attrs...))
	}
}

var _ observe.Observer = (*observer)(nil)

func (o *observer) WithParent(ctx, parent context.Context) context.Context {
	sc := trace.SpanContextFromContext(parent)
	if !sc.IsValid() {
		return ctx
	}
	return trace.ContextWithSpanContext(ctx, sc)
}
