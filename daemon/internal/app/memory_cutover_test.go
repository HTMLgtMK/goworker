package app

import (
	"errors"
	"path/filepath"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
)

func TestMemoryCutoverMarkerSurvivesRestartAndRejectsLegacyRollback(t *testing.T) {
	configDir, dataDir := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "memory")
	profile, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	ownerID := profile.ownerID
	if got, err := profile.resolveBackend(runtimeconfig.MemoryBackendLegacy); err != nil || got != runtimeconfig.MemoryBackendLegacy {
		t.Fatalf("legacy backend before cutover = %q, %v; want legacy", got, err)
	}
	if err := profile.activateCutover("service"); err != nil {
		t.Fatalf("activate service cutover: %v", err)
	}
	if err := profile.Close(); err != nil {
		t.Fatalf("close profile: %v", err)
	}

	profile, err = openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("reopen profile after cutover: %v", err)
	}
	defer profile.Close()
	if profile.ownerID != ownerID {
		t.Fatalf("owner after cutover = %q, want %q", profile.ownerID, ownerID)
	}
	if _, err := profile.resolveBackend(runtimeconfig.MemoryBackendLegacy); err == nil {
		t.Fatal("restored legacy backend was accepted after persistent cutover")
	}
	if got, err := profile.resolveBackend(runtimeconfig.MemoryBackendService); err != nil || got != runtimeconfig.MemoryBackendService {
		t.Fatalf("service backend after cutover = %q, %v; want service", got, err)
	}
	manualRecovery := runtimeconfig.DefaultMemory()
	manualRecovery.Backend = runtimeconfig.MemoryBackendService
	manualRecovery.Service.Automatic = false
	if err := manualRecovery.Validate(); err != nil {
		t.Fatalf("manual service recovery after rollback request: %v", err)
	}
}

func TestMemoryCutoverBeforeMarkerRestartKeepsLegacy(t *testing.T) {
	configDir, dataDir := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "memory")
	profile, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	if err := profile.Close(); err != nil {
		t.Fatalf("close profile before cutover: %v", err)
	}

	profile, err = openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("reopen profile before cutover: %v", err)
	}
	defer profile.Close()
	if got, err := profile.resolveBackend(runtimeconfig.MemoryBackendLegacy); err != nil || got != runtimeconfig.MemoryBackendLegacy {
		t.Fatalf("backend without cutover marker = %q, %v; want legacy", got, err)
	}
	if _, err := profile.resolveBackend(runtimeconfig.MemoryBackendService); err == nil {
		t.Fatal("service backend was accepted without a durable cutover marker")
	}
}

func TestMemoryCutoverDatabaseMustRemainBoundToProfileOwner(t *testing.T) {
	configDir, dataDir := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "memory")
	profile, err := openMemoryProfile(configDir, dataDir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	defer profile.Close()

	databasePath := filepath.Join(dataDir, "service.sqlite")
	store, err := sqlite.Open(databasePath, profile.ownerID)
	if err != nil {
		t.Fatalf("open service store for profile owner: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close service store: %v", err)
	}
	wrongOwnerStore, err := sqlite.Open(databasePath, memory.OwnerID("different-profile"))
	if wrongOwnerStore != nil {
		_ = wrongOwnerStore.Close()
	}
	if !errors.Is(err, memory.ErrOwnerMismatch) {
		t.Fatalf("open same service database under another profile owner error = %v, want ErrOwnerMismatch", err)
	}
}
