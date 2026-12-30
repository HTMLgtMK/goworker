//go:build !unix

package app

import (
	"errors"
	"os"
)

// errProfileLockUnavailable fails closed on platforms without the repository's
// verified flock implementation; opening a profile without mutual exclusion is unsafe.
var errProfileLockUnavailable = errors.New("memory profile: cross-process locking unavailable")

func lockMemoryDirectories(...string) ([]*os.File, error) {
	return nil, errProfileLockUnavailable
}

func closeMemoryLocks([]*os.File) error { return nil }
