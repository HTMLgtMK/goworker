//go:build unix

package scheduler

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func lockStore(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("scheduler: store locked: %w", err)
	}
	return f, nil
}
