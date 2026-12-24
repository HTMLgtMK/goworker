//go:build !unix

package scheduler

import (
	"errors"
	"os"
)

func lockStore(string) (*os.File, error) {
	return nil, errors.New("scheduler: safe store locking unavailable on this platform")
}
