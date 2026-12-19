package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadMemoryServiceDefaultsAndYAMLOverrides(t *testing.T) {
	t.Setenv("GOWORKER_CONFIG_DIR", filepath.Join(t.TempDir(), "profile"))
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(`memory:
  backend: service
  service:
    idle_seconds: 2400
    http:
      enabled: false
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := Load(path)
	if cfg == nil {
		t.Fatal("Load returned nil for valid memory service config")
	}
	if cfg.Memory.Backend != "service" || cfg.Memory.Service.IdleSeconds != 2400 {
		t.Fatalf("YAML memory overrides not applied: %+v", cfg.Memory)
	}
	if cfg.Memory.Service.Automatic || cfg.Memory.Service.HTTP.Enabled {
		t.Fatalf("disabled defaults changed: %+v", cfg.Memory.Service)
	}
	if cfg.Memory.Service.DailyTokens != 40000 || cfg.Memory.Service.MaxAttempts != 3 {
		t.Fatalf("omitted fields did not retain defaults: %+v", cfg.Memory.Service)
	}
}

func TestLoadRejectsInvalidMemoryServiceConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		data string
	}{
		{
			name: "automatic processing cannot inherit chat provider",
			data: `memory:
  backend: service
  service:
    automatic: true
`,
		},
		{
			name: "HTTP requires a token file",
			data: `memory:
  service:
    http:
      enabled: true
`,
		},
		{
			name: "zero daily budget",
			data: `memory:
  service:
    daily_tokens: 0
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.data), 0o600); err != nil {
				t.Fatal(err)
			}
			if cfg := Load(path); cfg != nil {
				t.Fatalf("Load(%s) = %+v, want invalid config", tc.name, cfg.Memory.Service)
			}
		})
	}
}
