package sqlite

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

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
