package app

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"

	memory "github.com/tinguo/goworker/ai-memory"
)

const (
	profileManifestName   = "memory-profile.json"
	memoryProfileLockFile = ".memory-profile.lock"
	memoryProfileVersion  = 1
)

type cutoverManifest struct {
	DataDomain string `json:"data_domain"`
}

type profileManifest struct {
	Version int              `json:"version"`
	OwnerID memory.OwnerID   `json:"owner_id"`
	Cutover *cutoverManifest `json:"cutover,omitempty"`
}

type memoryProfile struct {
	ownerID  memory.OwnerID
	locks    []*os.File
	once     sync.Once
	closeErr error
}

func openMemoryProfile(configDir, dataDir string) (*memoryProfile, error) {
	if strings.TrimSpace(configDir) == "" || strings.TrimSpace(dataDir) == "" {
		return nil, fmt.Errorf("memory profile: config and data directories are required")
	}
	canonicalConfigDir, err := ensurePrivateDirectory(configDir)
	if err != nil {
		return nil, fmt.Errorf("memory profile: prepare config directory: %w", err)
	}
	canonicalDataDir, err := ensurePrivateDirectory(dataDir)
	if err != nil {
		return nil, fmt.Errorf("memory profile: prepare data directory: %w", err)
	}
	if canonicalConfigDir == canonicalDataDir {
		return nil, fmt.Errorf("memory profile: config and data directories must be distinct")
	}

	locks, err := lockMemoryDirectories(canonicalConfigDir, canonicalDataDir)
	if err != nil {
		return nil, err
	}
	profile := &memoryProfile{locks: locks}
	ownerID, err := loadOrCreateProfileOwner(canonicalConfigDir, canonicalDataDir)
	if err != nil {
		_ = profile.Close()
		return nil, err
	}
	profile.ownerID = ownerID
	return profile, nil
}

func ensurePrivateDirectory(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(absolute, 0o700); err != nil {
		return "", err
	}
	canonical, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", err
	}
	if err := os.Chmod(canonical, 0o700); err != nil {
		return "", err
	}
	return filepath.Clean(canonical), nil
}

func lockMemoryDirectories(directories ...string) ([]*os.File, error) {
	unique := make(map[string]struct{}, len(directories))
	ordered := make([]string, 0, len(directories))
	for _, directory := range directories {
		if _, exists := unique[directory]; exists {
			continue
		}
		unique[directory] = struct{}{}
		ordered = append(ordered, directory)
	}
	sort.Strings(ordered)

	locks := make([]*os.File, 0, len(ordered))
	for _, directory := range ordered {
		path := filepath.Join(directory, memoryProfileLockFile)
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
		if err != nil {
			_ = closeMemoryLocks(locks)
			return nil, fmt.Errorf("memory profile: open lock %s: %w", path, err)
		}
		if err := file.Chmod(0o600); err != nil {
			_ = file.Close()
			_ = closeMemoryLocks(locks)
			return nil, fmt.Errorf("memory profile: secure lock %s: %w", path, err)
		}
		if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = file.Close()
			_ = closeMemoryLocks(locks)
			return nil, fmt.Errorf("memory profile: lock %s: %w", directory, err)
		}
		locks = append(locks, file)
	}
	return locks, nil
}

func closeMemoryLocks(locks []*os.File) error {
	var errs []error
	for i := len(locks) - 1; i >= 0; i-- {
		if err := syscall.Flock(int(locks[i].Fd()), syscall.LOCK_UN); err != nil {
			errs = append(errs, err)
		}
		if err := locks[i].Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *memoryProfile) Close() error {
	p.once.Do(func() {
		p.closeErr = closeMemoryLocks(p.locks)
	})
	return p.closeErr
}

func loadOrCreateProfileOwner(configDir, dataDir string) (memory.OwnerID, error) {
	manifestPath := filepath.Join(configDir, profileManifestName)
	info, err := os.Lstat(manifestPath)
	if err == nil {
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("memory profile: manifest is not a regular file")
		}
		if err := os.Chmod(manifestPath, 0o600); err != nil {
			return "", fmt.Errorf("memory profile: secure manifest: %w", err)
		}
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			return "", fmt.Errorf("memory profile: read manifest: %w", err)
		}
		manifest, err := parseProfileManifest(data)
		if err != nil {
			return "", fmt.Errorf("memory profile: decode manifest: %w", err)
		}
		return manifest.OwnerID, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("memory profile: inspect manifest: %w", err)
	}

	existing, err := hasExistingProfileData(dataDir)
	if err != nil {
		return "", fmt.Errorf("memory profile: inspect data directory: %w", err)
	}
	if existing {
		return "", fmt.Errorf("memory profile: existing data has no owner manifest: %w", memory.ErrOwnerMismatch)
	}
	ownerID, err := newOwnerID()
	if err != nil {
		return "", fmt.Errorf("memory profile: generate owner: %w", err)
	}
	if err := writeProfileManifest(manifestPath, profileManifest{Version: memoryProfileVersion, OwnerID: ownerID}); err != nil {
		return "", fmt.Errorf("memory profile: persist owner: %w", err)
	}
	return ownerID, nil
}

func parseProfileManifest(data []byte) (profileManifest, error) {
	var manifest profileManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return profileManifest{}, err
	}
	if manifest.Version != memoryProfileVersion {
		return profileManifest{}, fmt.Errorf("unsupported manifest version %d", manifest.Version)
	}
	if err := manifest.OwnerID.Validate(); err != nil {
		return profileManifest{}, fmt.Errorf("invalid manifest owner: %w", err)
	}
	if manifest.Cutover != nil && strings.TrimSpace(manifest.Cutover.DataDomain) == "" {
		return profileManifest{}, fmt.Errorf("cutover manifest data domain is required")
	}
	return manifest, nil
}

func hasExistingProfileData(dataDir string) (bool, error) {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.Name() != memoryProfileLockFile {
			return true, nil
		}
	}
	return false, nil
}

func newOwnerID() (memory.OwnerID, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return memory.OwnerID("owner_" + hex.EncodeToString(id[:])), nil
}

func writeProfileManifest(path string, manifest profileManifest) error {
	data, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".memory-profile-*.tmp")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
