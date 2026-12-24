module github.com/tinguo/goworker/ai-runtime

go 1.27.1

require (
	github.com/tinguo/goworker/ai-core v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-memory v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-sandbox v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-session v0.0.0-00010101000000-000000000000
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp v1.48.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp v1.48.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/sdk v1.48.0
	go.opentelemetry.io/otel/sdk/metric v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
	go.opentelemetry.io/proto/otlp v1.11.0
	google.golang.org/protobuf v1.36.12
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/proto/slim/otlp v1.11.1 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/grpc v1.85.0 // indirect
	mvdan.cc/sh/v3 v3.15.0 // indirect
)

replace (
	github.com/tinguo/goworker/ai-core => ../ai-core
	github.com/tinguo/goworker/ai-memory => ../ai-memory
	github.com/tinguo/goworker/ai-sandbox => ../ai-sandbox
	github.com/tinguo/goworker/ai-session => ../ai-session
)
