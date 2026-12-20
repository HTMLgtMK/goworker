package app

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMemoryProfileAllowsLegacyMemoryDirectoriesBeforeCutover(t *testing.T) {
	configDir := filepath.Join(t.TempDir(), "config")
	dataDir := filepath.Join(t.TempDir(), "memory")
	if err := os.MkdirAll(filepath.Join(dataDir, "ltm"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "mtm"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "ltm", "facts.jsonl"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	profile, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open legacy profile for import: %v", err)
	}
	defer profile.Close()
	if _, cutover := profile.CutoverDomain(); cutover {
		t.Fatal("profile was cut over during open")
	}
}
