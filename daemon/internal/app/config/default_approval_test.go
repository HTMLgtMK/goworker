package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDefaultApprovalModeConfiguration(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{{"", true}, {"manual", true}, {"auto", true}, {"accept_edits", false}, {"typo", false}} {
		t.Run(tc.value, func(t *testing.T) {
			cfg := Default()
			cfg.Session.DefaultApprovalMode = tc.value
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := Save(cfg, path); (err == nil) != tc.valid {
				t.Fatalf("Save error = %v", err)
			}
			if tc.valid {
				loaded := Load(path)
				if loaded == nil || loaded.Session.DefaultApprovalMode != tc.value {
					t.Fatalf("round trip: %#v", loaded)
				}
			} else {
				if err := os.WriteFile(path, []byte("session:\n  default_approval_mode: "+tc.value+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
				if Load(path) != nil {
					t.Fatal("invalid mode accepted")
				}
			}
		})
	}
	cfg := Default()
	if err := cfg.SetField("session.default_approval_mode", "auto"); err != nil {
		t.Fatal(err)
	}
	if err := cfg.SetField("session.default_approval_mode", "invalid"); err == nil || cfg.Session.DefaultApprovalMode != "auto" {
		t.Fatal("invalid set changed config")
	}
}
