package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/observe"
	"github.com/tinguo/goworker/ai-runtime/provider/openai"
	"github.com/tinguo/goworker/ai-sandbox"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestDisabledAndConfigValidation(t *testing.T) {
	r, err := New(t.Context(), Config{})
	if err != nil || r != nil || r.Observer() != nil {
		t.Fatalf("disabled runtime=%v, %v", r, err)
	}
	if err := r.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"ftp://host", "http://user:pass@host", "http://host?secret=x", "http://"} {
		if _, err := New(t.Context(), Config{Enabled: true, Endpoint: endpoint}); err == nil {
			t.Errorf("accepted invalid endpoint %q", endpoint)
		}
	}
}

func TestObservationNoDoubleRecordAndSamplingIndependent(t *testing.T) {
	reader := metric.NewManualReader()
	mp := metric.NewMeterProvider(metric.WithReader(reader))
	defer mp.Shutdown(context.Background())
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	defer tp.Shutdown(context.Background())
	o, err := newObserver(tp.Tracer("test"), mp.Meter("test"), "pc")
	if err != nil {
		t.Fatal(err)
	}
	ctx := observe.WithObserver(t.Context(), o)
	_, obs := observe.StartObservation(ctx, observe.Operation{Name: observe.ObserveInference, Provider: "fixture", Model: "model", RunID: "private-run", SessionID: "private-session"})
	obs.Mark(observe.FirstChunk)
	obs.Mark(observe.FirstChunk)
	obs.Mark(observe.FirstText)
	obs.Mark(observe.FirstText)
	obs.End(core.OutcomeSuccess)
	obs.End(core.OutcomeError)
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	counts := map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if h, ok := m.Data.(metricdata.Histogram[float64]); ok {
				for _, p := range h.DataPoints {
					counts[m.Name] += p.Count
					for _, key := range []attribute.Key{"goworker.run.id", "goworker.session.id"} {
						if _, ok := p.Attributes.Value(key); ok {
							t.Fatalf("identifier %s leaked", key)
						}
					}
				}
			}
		}
	}
	for _, name := range []string{"gen_ai.client.inference.duration", "gen_ai.client.inference.time_to_first_chunk", "goworker.llm.first_text.duration"} {
		if counts[name] != 1 {
			t.Errorf("%s count=%d, want 1", name, counts[name])
		}
	}
}

func TestManagedRunExportsOTLPThroughHTTP(t *testing.T) {
	// A Collector-shaped HTTP receiver exercises the real OTLP SDK, including
	// signal-specific paths, protobuf serialization and shutdown flushing.
	var mu sync.Mutex
	var traces []*tracepb.ExportTraceServiceRequest
	var metrics []*metricspb.ExportMetricsServiceRequest
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/ingest/v1/traces":
			var req tracepb.ExportTraceServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			traces = append(traces, &req)
		case "/ingest/v1/metrics":
			var req metricspb.ExportMetricsServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			metrics = append(metrics, &req)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()
	rt, err := New(t.Context(), Config{Enabled: true, Endpoint: receiver.URL + "/ingest", Platform: "android"})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Shutdown(context.Background())

	var calls atomic.Int32
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch calls.Add(1) {
		case 1:
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"fixture\",\"arguments\":\"{\\\"q\\\":\\\"PRIVATE_ARGUMENT\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n")
		default:
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"PRIVATE_ANSWER\"},\"finish_reason\":\"stop\"}]}\n\n")
		}
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3,\"total_tokens\":11}}\n\ndata: [DONE]\n\n")
	}))
	defer llm.Close()
	p := openai.NewProvider("fixture-provider", llm.URL, "PRIVATE_KEY", "fixture-model", llm.Client())
	p.SetObserver(rt.Observer())
	cfg := runtimeconfig.Default()
	var toolRan atomic.Bool
	s := runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config: cfg, Observer: rt.Observer(),
		CollectTools: func(_ *sandbox.Config, _ runtimeagent.ToolCollectionOptions) []core.Tool {
			return []core.Tool{{Name: "fixture", Description: "fixture", Execute: func(context.Context, map[string]any) (string, error) {
				toolRan.Store(true)
				return "PRIVATE_RESULT", nil
			}}}
		},
		NewProvider: func(*runtimeconfig.Config) (core.Provider, error) { return p, nil },
	})
	m := runtimeagent.NewSessionManager()
	defer m.Close()
	if err := m.Register(runtimeagent.NewSessionRuntime("session-fixture", s)); err != nil {
		t.Fatal(err)
	}
	parent, acp := observe.StartObservation(observe.WithObserver(t.Context(), rt.Observer()), observe.Operation{Name: observe.ObserveACP, SessionID: "session-fixture"})
	h, err := m.StartRun("session-fixture", runtimeagent.RunRequest{Input: core.TextInput("PRIVATE_PROMPT"), LifecycleParent: parent}, runtimeagent.RunCallbacks{Decide: func(req *hitl.InterruptRequest) hitl.Decision {
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionApprove}
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	res, err := h.Wait(ctx)
	if err != nil || res.State != runtimeagent.RunCompleted || !toolRan.Load() || calls.Load() != 2 {
		t.Fatalf("run=%+v err=%v tool=%v calls=%d", res, err, toolRan.Load(), calls.Load())
	}
	acp.End(core.OutcomeSuccess)
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	names := map[string]int{}
	var traceID string
	for _, req := range traces {
		for _, rs := range req.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				for _, span := range ss.Spans {
					names[span.Name]++
					if traceID == "" {
						traceID = string(span.TraceId)
					}
					if string(span.TraceId) != traceID {
						t.Errorf("unrelated trace for %s", span.Name)
					}
				}
			}
		}
	}
	for _, name := range []string{observe.ObserveACP, observe.ObserveRun, observe.ObserveQueue, observe.ObserveInput, observe.ObserveInference, observe.ObserveTool, observe.ObserveApproval, observe.ObserveExecute, observe.ObservePersist} {
		if names[name] == 0 {
			t.Errorf("missing span %s; names=%v", name, names)
		}
	}
	if names[observe.ObserveInference] != 2 {
		t.Errorf("inference count: %v", names)
	}
	var metricNames = map[string]bool{}
	latestSums := map[string]float64{}
	for _, req := range metrics {
		for _, rs := range req.ResourceMetrics {
			for _, sm := range rs.ScopeMetrics {
				for _, m := range sm.Metrics {
					metricNames[m.Name] = true
					if h := m.GetHistogram(); h != nil {
						for _, dp := range h.DataPoints {
							latestSums[m.Name] = dp.GetSum()
						}
					}
				}
			}
		}
	}
	for _, name := range []string{"goworker.run.duration", "goworker.run.first_text.duration", "gen_ai.client.inference.duration", "gen_ai.client.inference.time_to_first_chunk", "goworker.tool.execute.duration", "gen_ai.client.token.usage"} {
		if !metricNames[name] {
			t.Errorf("missing metric %s; have %v", name, metricNames)
		}
	}
	if latestSums["goworker.run.model.rounds"] != 2 || latestSums["goworker.run.tool.calls"] != 1 {
		t.Fatalf("per-run middleware counts lost: %+v", latestSums)
	}
	data, _ := json.Marshal([]any{traces, metrics})
	if strings.Contains(string(data), "PRIVATE_") {
		t.Fatal("private payload leaked to OTLP")
	}
}

func TestCancelledParentDoesNotCancelRunContext(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSyncer(exp))
	defer tp.Shutdown(context.Background())
	mp := metric.NewMeterProvider()
	defer mp.Shutdown(context.Background())
	o, err := newObserver(tp.Tracer("test"), mp.Meter("test"), "pc")
	if err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithCancel(observe.WithObserver(t.Context(), o))
	parent, root := observe.StartObservation(parent, observe.Operation{Name: observe.ObserveACP})
	cancel()
	host := observe.WithObserver(context.Background(), o)
	runCtx := observe.WithObservationParent(host, parent)
	if runCtx.Err() != nil {
		t.Fatal("request cancellation leaked into run context")
	}
	_, child := observe.StartObservation(runCtx, observe.Operation{Name: observe.ObserveRun})
	child.End(core.OutcomeSuccess)
	root.End(core.OutcomeCancelled)
	spans := exp.GetSpans()
	if len(spans) != 2 || spans[0].Parent.SpanID() != spans[1].SpanContext.SpanID() {
		t.Fatalf("parent not retained: %+v", spans)
	}
}

func TestExporterBlockedDoesNotBlockRecording(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/traces" {
			once.Do(func() { close(entered) })
			<-release
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	r, err := New(t.Context(), Config{Enabled: true, Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Shutdown(context.Background())
	defer close(release)
	ctx := observe.WithObserver(t.Context(), r.Observer())
	_, first := observe.StartObservation(ctx, observe.Operation{Name: observe.ObserveRun})
	first.End(core.OutcomeSuccess)
	flushed := make(chan error, 1)
	go func() { flushed <- r.traces.ForceFlush(t.Context()) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("export not reached")
	}
	recorded := make(chan struct{})
	go func() {
		_, obs := observe.StartObservation(ctx, observe.Operation{Name: observe.ObserveRun})
		obs.End(core.OutcomeSuccess)
		close(recorded)
	}()
	select {
	case <-recorded:
	case <-time.After(time.Second):
		t.Fatal("export blocked business-path recording")
	}
}

func TestProviderErrorAndFallbackAreSeparateAttempts(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSyncer(exp))
	defer tp.Shutdown(context.Background())
	mp := metric.NewMeterProvider()
	defer mp.Shutdown(context.Background())
	o, err := newObserver(tp.Tracer("test"), mp.Meter("test"), "pc")
	if err != nil {
		t.Fatal(err)
	}
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			http.Error(w, "PRIVATE_UPSTREAM_ERROR", 503)
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`)
	}))
	defer srv.Close()
	p := openai.NewProvider("fixture", srv.URL, "key", "model", srv.Client())
	p.SetObserver(o)
	req := &core.ChatRequest{}
	if _, err := p.ChatStream(t.Context(), req); err == nil {
		t.Fatal("expected stream setup failure")
	}
	if _, err := p.Chat(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("got %d attempts", len(spans))
	}
	for i, want := range []string{core.OutcomeError, core.OutcomeSuccess} {
		attrs := attribute.NewSet(spans[i].Attributes...)
		v, ok := attrs.Value("outcome")
		if !ok || v.AsString() != want {
			t.Fatalf("attempt %d outcome=%v", i, v)
		}
		for _, a := range spans[i].Attributes {
			if strings.Contains(a.Value.Emit(), "PRIVATE_") {
				t.Fatal("upstream detail leaked")
			}
		}
	}
}
