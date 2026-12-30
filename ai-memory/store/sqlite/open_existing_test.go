package sqlite

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestOpenExistingRequiresAnOwnerBoundDatabase(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, path string)
	}{
		{
			name: "missing",
		},
		{
			name: "empty",
			setup: func(t *testing.T, path string) {
				if err := os.WriteFile(path, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "memory.sqlite")
			if tc.setup != nil {
				tc.setup(t, path)
			}
			store, err := OpenExisting(path, "owner-a")
			if store != nil {
				_ = store.Close()
			}
			if err == nil || !errors.Is(err, memory.ErrOwnerMismatch) {
				t.Fatalf("OpenExisting error = %v, want owner mismatch", err)
			}
		})
	}
}
