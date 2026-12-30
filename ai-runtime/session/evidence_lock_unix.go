//go:build unix

package session

import (
	"errors"
	"os"
	"syscall"
)

func openEvidenceFile(path string) (*os.File, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func lockEvidenceStore(file *os.File) error {
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return errors.Join(ErrStoreLocked, err)
	}
	return nil
}

func unlockEvidenceStore(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
}
