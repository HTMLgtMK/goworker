//go:build unix

package app

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"syscall"
)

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
