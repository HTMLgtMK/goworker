package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWorkflowDefaultsDisabled(t *testing.T) {
	cfg := Default()
	if cfg.Workflow.Enabled {
		t.Fatal("workflow must be disabled by default")
	}
	if cfg.Workflow.Socket != "" || cfg.Workflow.Database != "" {
		t.Fatalf("empty workflow config should keep default paths empty: %+v", cfg.Workflow)
	}
}

func TestLoadWorkflowConfigYAMLOverrides(t *testing.T) {
	t.Setenv("GOWORKER_CONFIG_DIR", filepath.Join(t.TempDir(), "profile"))
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(`workflow:
  enabled: true
  socket: /tmp/custom/api.sock
  database: /tmp/custom/workflow.db
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := Load(path)
	if cfg == nil {
		t.Fatal("Load returned nil for valid workflow config")
	}
	if !cfg.Workflow.Enabled {
		t.Fatal("workflow.enabled override not applied")
	}
	if cfg.Workflow.Socket != "/tmp/custom/api.sock" || cfg.Workflow.Database != "/tmp/custom/workflow.db" {
		t.Fatalf("workflow path overrides not applied: %+v", cfg.Workflow)
	}
}

func TestLoadWorkflowSectionAbsentStaysDisabled(t *testing.T) {
	t.Setenv("GOWORKER_CONFIG_DIR", filepath.Join(t.TempDir(), "profile"))
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("log:\n  level: info\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Load(path)
	if cfg == nil {
		t.Fatal("Load returned nil")
	}
	if cfg.Workflow.Enabled {
		t.Fatal("absent workflow section must not enable the service")
	}
}
