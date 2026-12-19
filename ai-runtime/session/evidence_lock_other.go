//go:build !unix

package session

import (
	"os"
)

func openEvidenceFile(string) (*os.File, error) { return nil, ErrLockUnavailable }

func lockEvidenceStore(*os.File) error { return ErrLockUnavailable }

func unlockEvidenceStore(*os.File) error { return ErrLockUnavailable }
