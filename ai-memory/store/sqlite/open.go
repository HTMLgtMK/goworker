package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	memory "github.com/tinguo/goworker/ai-memory"
	_ "modernc.org/sqlite"
)

type Store struct {
	db       *sql.DB
	ownerID  memory.OwnerID
	once     sync.Once
	closeErr error
}

func Open(path string, ownerID memory.OwnerID) (*Store, error) {
	return open(path, ownerID, false)
}

func OpenExisting(path string, ownerID memory.OwnerID) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("sqlite: database path is required")
	}
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: resolve database path: %w", err)
	}
	info, err := os.Lstat(absolutePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("sqlite: existing database is missing: %w", memory.ErrOwnerMismatch)
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: inspect existing database: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("sqlite: database path is not a regular file: %w", memory.ErrOwnerMismatch)
	}
	return open(path, ownerID, true)
}

func open(path string, ownerID memory.OwnerID, requireBoundDatabase bool) (*Store, error) {
	if err := ownerID.Validate(); err != nil {
		return nil, fmt.Errorf("sqlite: invalid owner: %w", err)
	}
	absolutePath, err := prepareDatabasePath(path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: prepare database: %w", err)
	}
	db, err := sql.Open("sqlite", databaseDSN(absolutePath))
	if err != nil {
		return nil, fmt.Errorf("sqlite: open database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := db.PingContext(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("sqlite: verify database: %w", err)
	}
	if err := verifyConnectionSettings(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := bindDatabaseOwner(db, ownerID, !requireBoundDatabase); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := initializeSchema(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := os.Chmod(absolutePath, 0o600); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("sqlite: secure database file: %w", err)
	}
	return &Store{db: db, ownerID: ownerID}, nil
}

func prepareDatabasePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("database path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	directory := filepath.Dir(absolute)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", err
	}
	canonicalDirectory, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return "", err
	}
	if err := os.Chmod(canonicalDirectory, 0o700); err != nil {
		return "", err
	}
	absolute = filepath.Join(canonicalDirectory, filepath.Base(absolute))
	info, err := os.Lstat(absolute)
	if err == nil {
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("database path is not a regular file")
		}
		return absolute, os.Chmod(absolute, 0o600)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	file, err := os.OpenFile(absolute, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
		info, statErr := os.Lstat(absolute)
		if statErr != nil {
			return "", statErr
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("database path is not a regular file")
		}
		return absolute, os.Chmod(absolute, 0o600)
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	return absolute, nil
}

func bindDatabaseOwner(db *sql.DB, ownerID memory.OwnerID, allowInitialize bool) error {
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin owner binding: %w", err)
	}
	defer tx.Rollback()

	var tableCount int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`).Scan(&tableCount); err != nil {
		return fmt.Errorf("sqlite: inspect database schema: %w", err)
	}
	if tableCount == 0 {
		if !allowInitialize {
			return fmt.Errorf("sqlite: existing database has no owner binding: %w", memory.ErrOwnerMismatch)
		}
		if _, err := tx.Exec(`CREATE TABLE memory_metadata (singleton INTEGER PRIMARY KEY CHECK (singleton = 1), owner_id TEXT NOT NULL)`); err != nil {
			return fmt.Errorf("sqlite: create owner metadata: %w", err)
		}
		if _, err := tx.Exec(`INSERT INTO memory_metadata (singleton, owner_id) VALUES (1, ?)`, string(ownerID)); err != nil {
			return fmt.Errorf("sqlite: bind database owner: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("sqlite: commit owner binding: %w", err)
		}
		return nil
	}

	var metadataTables int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'memory_metadata'`).Scan(&metadataTables); err != nil {
		return fmt.Errorf("sqlite: inspect owner metadata: %w", err)
	}
	if metadataTables == 0 {
		return fmt.Errorf("sqlite: existing database has no owner binding: %w", memory.ErrOwnerMismatch)
	}

	var boundOwner string
	if err := tx.QueryRow(`SELECT owner_id FROM memory_metadata WHERE singleton = 1`).Scan(&boundOwner); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("sqlite: existing database has no owner binding: %w", memory.ErrOwnerMismatch)
		}
		return fmt.Errorf("sqlite: read database owner: %w", err)
	}
	if boundOwner != string(ownerID) {
		return fmt.Errorf("sqlite: database belongs to another owner: %w", memory.ErrOwnerMismatch)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit owner verification: %w", err)
	}
	return nil
}

func (s *Store) OwnerID() memory.OwnerID {
	return s.ownerID
}

func (s *Store) Close() error {
	s.once.Do(func() {
		s.closeErr = s.db.Close()
	})
	return s.closeErr
}

func databaseDSN(path string) string {
	query := url.Values{
		"_busy_timeout": {"1000"},
		"_foreign_keys": {"on"},
		"_journal_mode": {"DELETE"},
		"_synchronous":  {"FULL"},
		"_txlock":       {"immediate"},
	}
	databaseURI := url.URL{Scheme: "file", Path: path}
	databaseURI.RawQuery = query.Encode()
	return databaseURI.String()
}

func verifyConnectionSettings(db *sql.DB) error {
	var foreignKeys, synchronous int
	var journalMode string
	if err := db.QueryRow(`PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		return fmt.Errorf("sqlite: verify foreign key enforcement: %w", err)
	}
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		return fmt.Errorf("sqlite: verify journal mode: %w", err)
	}
	if err := db.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil {
		return fmt.Errorf("sqlite: verify synchronous mode: %w", err)
	}
	if foreignKeys != 1 || !strings.EqualFold(journalMode, "delete") || synchronous != 2 {
		return fmt.Errorf("sqlite: unsafe connection settings: foreign_keys=%d journal_mode=%q synchronous=%d", foreignKeys, journalMode, synchronous)
	}
	return nil
}
