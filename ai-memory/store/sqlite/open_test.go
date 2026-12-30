package sqlite

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	_ "modernc.org/sqlite"
)

func TestOpenBindsDatabaseToOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	first, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open first owner: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first owner: %v", err)
	}

	reopened, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("reopen matching owner: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened store: %v", err)
	}

	other, err := Open(path, "owner-b")
	if other != nil {
		_ = other.Close()
	}
	if err == nil {
		t.Fatal("open with a different owner succeeded")
	}
	if !errors.Is(err, memory.ErrOwnerMismatch) {
		t.Fatalf("wrong-owner error = %v, want ErrOwnerMismatch", err)
	}
}

func TestOpenRejectsExistingUnboundOrCorruptDatabase(t *testing.T) {
	for _, tc := range []struct {
		name   string
		create func(t *testing.T, path string)
	}{
		{
			name: "unbound",
			create: func(t *testing.T, path string) {
				db, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.Exec(`CREATE TABLE preexisting (id INTEGER)`); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "corrupt",
			create: func(t *testing.T, path string) {
				if err := os.WriteFile(path, []byte("not a SQLite database"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "memory.sqlite")
			tc.create(t, path)
			store, err := Open(path, "owner-a")
			if store != nil {
				_ = store.Close()
			}
			if err == nil {
				t.Fatal("open existing database without a valid owner marker succeeded")
			}
		})
	}
}

func TestOpenRejectsEmptyOwnerMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE memory_metadata (singleton INTEGER PRIMARY KEY, owner_id TEXT NOT NULL)`); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := Open(path, "owner-a")
	if store != nil {
		_ = store.Close()
	}
	if err == nil {
		t.Fatal("database with an empty owner marker was accepted")
	}
}

func TestOpenRejectsInvalidDatabaseTargets(t *testing.T) {
	base := t.TempDir()
	file := filepath.Join(base, "regular-file")
	if err := os.WriteFile(file, []byte("not a database"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(file, "memory.sqlite"), "owner-a"); err == nil {
		t.Fatal("database path beneath a regular file was accepted")
	}
	link := filepath.Join(base, "memory.sqlite")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(link, "owner-a"); err == nil {
		t.Fatal("symlinked database target was accepted")
	}
	if _, err := Open("", "owner-a"); err == nil {
		t.Fatal("empty database path was accepted")
	}
}

func TestOpenCreatesPrivateDatabaseAndDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "memory")
	path := filepath.Join(dir, "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	for name, want := range map[string]os.FileMode{dir: 0o700, path: 0o600} {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("mode %s = %#o, want %#o", name, want, got)
		}
	}
}

func TestOpenRejectsEmptyOwner(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "memory.sqlite"), "")
	if err == nil {
		t.Fatal("open with empty owner succeeded")
	}
	if store != nil {
		t.Fatalf("open error returned a store: %v", store)
	}
}
