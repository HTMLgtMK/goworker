//go:build memory_sqlite_smoke

package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func TestDriverOpenWriteRollbackReopen(t *testing.T) {
	if err := sqlite.RunSmoke(filepath.Join(t.TempDir(), "smoke.db")); err != nil {
		t.Fatal(err)
	}
}
