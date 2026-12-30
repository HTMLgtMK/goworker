package sqlite

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestOpenExistingRejectsDirectoryAndBlankPaths(t *testing.T) {
	directoryPath := filepath.Join(t.TempDir(), "directory.sqlite")
	if err := os.Mkdir(directoryPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenExisting(directoryPath, "owner-a"); !errors.Is(err, memory.ErrOwnerMismatch) {
		t.Fatalf("directory database path error = %v", err)
	}
	if _, err := OpenExisting("", "owner-a"); err == nil {
		t.Fatal("blank existing database path was accepted")
	}
}
