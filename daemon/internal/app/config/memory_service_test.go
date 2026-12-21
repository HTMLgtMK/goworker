package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestDefaultUsesServiceMemoryBackend(t *testing.T) {
	cfg := Default()
	if cfg.Memory.Backend != "service" {
		t.Fatalf("default memory backend = %q, want service", cfg.Memory.Backend)
	}
	if cfg.Memory.Service.Automatic || cfg.Memory.Service.HTTP.Enabled {
		t.Fatalf("default service automation or HTTP enabled: %+v", cfg.Memory.Service)
	}
}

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

func TestLoadRejectsUnsafeHTTPTokenFiles(t *testing.T) {
	for _, tc := range []struct {
		name     string
		contents string
		mode     os.FileMode
		missing  bool
		symlink  bool
	}{
		{name: "missing file", missing: true},
		{name: "permissive file", contents: "0123456789abcdef0123456789abcdef", mode: 0o644},
		{name: "weak token", contents: "short-token", mode: 0o600},
		{name: "repeated pattern", contents: "0123456789abcdef0123456789abcdef", mode: 0o600},
		{name: "low entropy", contents: "abcdefghabcdefghabcdefghabcdefgh", mode: 0o600},
		{name: "symlink", contents: "0123456789abcdef0123456789abcdef", mode: 0o600, symlink: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			tokenPath := filepath.Join(base, "token")
			if !tc.missing {
				target := tokenPath
				if tc.symlink {
					target = filepath.Join(base, "target")
				}
				if err := os.WriteFile(target, []byte(tc.contents), tc.mode); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(target, tc.mode); err != nil {
					t.Fatal(err)
				}
				if tc.symlink {
					if err := os.Symlink(target, tokenPath); err != nil {
						t.Fatal(err)
					}
				}
			}
			configPath := filepath.Join(base, "config.yaml")
			data := fmt.Sprintf("memory:\n  backend: service\n  service:\n    http:\n      enabled: true\n      token_file: %q\n", tokenPath)
			if err := os.WriteFile(configPath, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			if cfg := Load(configPath); cfg != nil {
				t.Fatalf("unsafe HTTP token file accepted: %+v", cfg.Memory.Service.HTTP)
			}
		})
	}
}

func TestLoadAcceptsPrivateMemoryHTTPTokenFile(t *testing.T) {
	var tokenBytes [32]byte
	if _, err := rand.Read(tokenBytes[:]); err != nil {
		t.Fatal(err)
	}
	token := hex.EncodeToString(tokenBytes[:])
	base := t.TempDir()
	tokenPath := filepath.Join(base, "token")
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(tokenPath, 0o600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(base, "config.yaml")
	data := fmt.Sprintf("memory:\n  backend: service\n  service:\n    http:\n      enabled: true\n      token_file: %q\n", tokenPath)
	if err := os.WriteFile(configPath, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Load(configPath)
	if cfg == nil || !cfg.Memory.Service.HTTP.Enabled {
		t.Fatalf("private HTTP token file was not accepted: %+v", cfg)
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

func TestLoadRejectsUnregisteredAutomaticMemoryProviderOrModel(t *testing.T) {
	for _, tc := range []struct {
		name         string
		providerName string
		model        string
	}{
		{name: "unknown provider", providerName: "missing-provider", model: "gpt-4o"},
		{name: "unknown model", providerName: "openai", model: "missing-model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			data := fmt.Sprintf(`memory:
  backend: service
  service:
    automatic: true
    provider_name: %q
    model: %q
`, tc.providerName, tc.model)
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}

			if cfg := Load(path); cfg != nil {
				t.Fatalf("Load accepted unregistered automatic memory %s %q/%q", tc.name, tc.providerName, tc.model)
			}
		})
	}
}

func TestSaveRejectsUnregisteredAutomaticMemoryProviderOrModel(t *testing.T) {
	for _, tc := range []struct {
		name         string
		providerName string
		model        string
	}{
		{name: "unknown provider", providerName: "missing-provider", model: "gpt-4o"},
		{name: "unknown model", providerName: "openai", model: "missing-model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			cfg.Memory.Backend = "service"
			cfg.Memory.Service.Automatic = true
			cfg.Memory.Service.ProviderName = tc.providerName
			cfg.Memory.Service.Model = tc.model
			path := filepath.Join(t.TempDir(), "config.yaml")

			if err := Save(cfg, path); err == nil {
				t.Fatalf("Save accepted unregistered automatic memory %s %q/%q", tc.name, tc.providerName, tc.model)
			}
		})
	}
}
