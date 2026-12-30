package app

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

const (
	memoryProfileManifest = "memory-profile.json"
	profileConfigEnv      = "GOWORKER_TEST_MEMORY_PROFILE_CONFIG"
	profileDataEnv        = "GOWORKER_TEST_MEMORY_PROFILE_DATA"
)

func TestParseProfileManifestCutoverDataDomain(t *testing.T) {
	manifest, err := parseProfileManifest([]byte(`{"version":1,"owner_id":"owner-a","cutover":{"data_domain":"service"}}`))
	if err != nil {
		t.Fatalf("parse valid cutover manifest: %v", err)
	}
	if manifest.Cutover == nil || manifest.Cutover.DataDomain != "service" {
		t.Fatalf("cutover = %+v, want service data domain", manifest.Cutover)
	}
}

func TestMemoryProfileOwnerPersistsAcrossReopen(t *testing.T) {
	configDir, dataDir := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "memory")
	first, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open first profile: %v", err)
	}
	ownerID := first.ownerID
	if err := first.Close(); err != nil {
		t.Fatalf("close first profile: %v", err)
	}

	second, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("reopen profile: %v", err)
	}
	defer second.Close()
	if ownerID == "" || second.ownerID != ownerID {
		t.Fatalf("owner after reopen = %q, want %q", second.ownerID, ownerID)
	}

	manifest, err := os.ReadFile(filepath.Join(configDir, memoryProfileManifest))
	if err != nil {
		t.Fatalf("read profile manifest: %v", err)
	}
	var metadata struct {
		OwnerID string `json:"owner_id"`
	}
	if err := json.Unmarshal(manifest, &metadata); err != nil {
		t.Fatalf("decode profile manifest: %v", err)
	}
	if metadata.OwnerID != string(ownerID) {
		t.Fatalf("manifest owner = %q, want %q", metadata.OwnerID, ownerID)
	}
}

func TestMemoryProfileRejectsCorruptOrMissingManifestForExistingStore(t *testing.T) {
	for _, tc := range []struct {
		name     string
		manifest string
	}{
		{name: "corrupt", manifest: "{"},
		{name: "missing"},
		{name: "unsupported version", manifest: `{"version":2,"owner_id":"owner-a"}`},
		{name: "empty owner", manifest: `{"version":1,"owner_id":""}`},
		{name: "invalid cutover", manifest: `{"version":1,"owner_id":"owner-a","cutover":{"data_domain":""}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configDir, dataDir := t.TempDir(), t.TempDir()
			if err := os.WriteFile(filepath.Join(dataDir, "database.sqlite"), []byte("existing store"), 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.manifest != "" {
				if err := os.WriteFile(filepath.Join(configDir, memoryProfileManifest), []byte(tc.manifest), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			profile, err := openMemoryProfile(configDir, dataDir)
			if profile != nil {
				_ = profile.Close()
			}
			if err == nil {
				t.Fatal("open existing store without valid profile binding succeeded")
			}
			if _, err := os.Stat(filepath.Join(configDir, memoryProfileManifest)); tc.name == "missing" && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("open provisioned a manifest for an unbound store: stat err = %v", err)
			}
		})
	}
}

func TestMemoryProfileRejectsDirectoryAliases(t *testing.T) {
	base := t.TempDir()
	configDir, dataDir := filepath.Join(base, "config"), filepath.Join(base, "data")
	first, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	defer first.Close()

	configAlias, dataAlias := filepath.Join(base, "config-alias"), filepath.Join(base, "data-alias")
	if err := os.Symlink(configDir, configAlias); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dataDir, dataAlias); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, config, data string
	}{
		{name: "config alias", config: configAlias, data: filepath.Join(base, "other-data")},
		{name: "data alias", config: filepath.Join(base, "other-config"), data: dataAlias},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile, err := openMemoryProfile(tc.config, tc.data)
			if profile != nil {
				_ = profile.Close()
			}
			if err == nil {
				t.Fatal("second profile admitted through a directory alias")
			}
		})
	}
}

func TestMemoryProfileRejectsConcurrentWriterProcess(t *testing.T) {
	configDir, dataDir := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "memory")
	profile, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	defer profile.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestMemoryProfileLockSubprocess$")
	cmd.Env = append(os.Environ(), profileConfigEnv+"="+configDir, profileDataEnv+"="+dataDir)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("lock subprocess: %v\n%s", err, output)
	}
}

func TestMemoryProfileLockSubprocess(t *testing.T) {
	configDir, dataDir := os.Getenv(profileConfigEnv), os.Getenv(profileDataEnv)
	if configDir == "" || dataDir == "" {
		return
	}
	profile, err := openMemoryProfile(configDir, dataDir)
	if err == nil {
		_ = profile.Close()
		t.Fatal("second process acquired a live profile")
	}
}

func TestMemoryProfileRejectsLockFileSymlink(t *testing.T) {
	base := t.TempDir()
	configDir, dataDir := filepath.Join(base, "config"), filepath.Join(base, "memory")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(base, "unrelated-file")
	if err := os.WriteFile(target, []byte("keep permissions"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(configDir, ".memory-profile.lock")); err != nil {
		t.Fatal(err)
	}

	profile, err := openMemoryProfile(configDir, dataDir)
	if profile != nil {
		_ = profile.Close()
	}
	if err == nil {
		t.Fatal("profile opened through a symlinked lock file")
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("symlink target mode = %#o, want %#o", got, 0o644)
	}
}

func TestMemoryProfileRejectsConfigPathThatIsAFile(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(configFile, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	if profile, err := openMemoryProfile(configFile, filepath.Join(t.TempDir(), "memory")); err == nil {
		_ = profile.Close()
		t.Fatal("profile accepted a regular file as its config directory")
	}
}

func TestMemoryProfileFilesArePrivate(t *testing.T) {
	configDir, dataDir := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "memory")
	profile, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	defer profile.Close()

	for path, want := range map[string]os.FileMode{
		configDir: 0o700,
		filepath.Join(configDir, memoryProfileManifest): 0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("mode %s = %#o, want %#o", path, got, want)
		}
	}
}
