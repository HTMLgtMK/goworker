package session

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
)

const evidenceIncarnationFile = ".memory-incarnation"

// EvidenceCommitter binds evidence commits to one session Store and host Authority.
type EvidenceCommitter struct {
	store     *Store
	authority memory.Authority
}

func NewEvidenceCommitter(store *Store, authority memory.Authority) (*EvidenceCommitter, error) {
	if store == nil || authority.OwnerID() == "" {
		return nil, errors.New("session: evidence committer requires a store and memory authority")
	}
	return &EvidenceCommitter{store: store, authority: authority}, nil
}

func (s *Store) EvidenceIncarnation() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ensureEvidenceIncarnationLocked()
}

func (c *EvidenceCommitter) CommitAdmittedInput(msgs []core.Message, inputMsgID string, grant memory.RunGrant) ([]core.Message, bool, error) {
	if c == nil || c.store == nil {
		return nil, false, errors.New("session: evidence committer is unavailable")
	}
	return c.store.CommitAdmittedInput(msgs, inputMsgID, c.authority, grant)
}

func readEvidenceIncarnation(dir string) (string, error) {
	path := filepath.Join(dir, evidenceIncarnationFile)
	file, err := openEvidenceFile(path)
	if err != nil {
		return "", fmt.Errorf("session: open memory incarnation: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() < 2 || info.Size() > 129 {
		return "", errors.New("session: invalid memory incarnation file")
	}
	pathInfo, err := os.Lstat(path)
	if err != nil || !pathInfo.Mode().IsRegular() || !os.SameFile(info, pathInfo) {
		return "", errors.New("session: memory incarnation changed during open")
	}
	data, err := io.ReadAll(io.LimitReader(file, 130))
	if err != nil {
		return "", fmt.Errorf("session: read memory incarnation: %w", err)
	}
	if len(data) < 2 || len(data) > 129 || data[len(data)-1] != '\n' || strings.ContainsAny(string(data[:len(data)-1]), "\r\n") {
		return "", errors.New("session: invalid memory incarnation")
	}
	incarnation := string(data[:len(data)-1])
	pathInfo, err = os.Lstat(path)
	openedInfo, statErr := file.Stat()
	if err != nil || statErr != nil || !pathInfo.Mode().IsRegular() || !os.SameFile(info, pathInfo) || !os.SameFile(info, openedInfo) {
		return "", errors.New("session: memory incarnation changed during read")
	}
	return incarnation, nil
}

func (s *Store) ensureEvidenceIncarnationLocked() (string, error) {
	if s.evidenceIncarnation != "" {
		return s.evidenceIncarnation, nil
	}
	path := filepath.Join(s.dir, evidenceIncarnationFile)
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("session: generate memory incarnation: %w", err)
	}
	generated := hex.EncodeToString(raw[:])
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		if _, writeErr := file.WriteString(generated + "\n"); writeErr != nil {
			_ = file.Close()
			_ = os.Remove(path)
			return "", fmt.Errorf("session: persist memory incarnation: %w", writeErr)
		}
		if syncErr := file.Sync(); syncErr != nil {
			_ = file.Close()
			return "", fmt.Errorf("session: sync memory incarnation: %w", syncErr)
		}
		if closeErr := file.Close(); closeErr != nil {
			return "", fmt.Errorf("session: close memory incarnation: %w", closeErr)
		}
		if err := syncDirectory(s.dir); err != nil {
			return "", fmt.Errorf("session: sync memory incarnation directory: %w", err)
		}
		s.evidenceIncarnation = generated
		return generated, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return "", fmt.Errorf("session: create memory incarnation: %w", err)
	}
	incarnation, err := readEvidenceIncarnation(s.dir)
	if err != nil {
		return "", err
	}
	s.evidenceIncarnation = incarnation
	return incarnation, nil
}
