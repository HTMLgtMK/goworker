package sqlite

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestOpenExistingReopensOnlyTheBoundOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	initial, err := Open(path, "owner-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenExisting(path, "owner-a")
	if err != nil {
		t.Fatalf("OpenExisting() owner match: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenExisting(path, "owner-b"); !errors.Is(err, memory.ErrOwnerMismatch) {
		t.Fatalf("OpenExisting() wrong owner error = %v", err)
	}
}

func TestSQLiteNullableAndTimeHelpers(t *testing.T) {
	if nullableTime(nil) != nil || nullableTime(ptrTime(time.Unix(10, 20))) != int64(10_000_000_020) {
		t.Fatal("nullableTime did not preserve optional UTC nanoseconds")
	}
	if boolInt(false) != 0 || boolInt(true) != 1 {
		t.Fatal("boolInt did not preserve both boolean values")
	}
	if !fromUnixNano(0).IsZero() || !fromUnixNano(123).Equal(time.Unix(0, 123).UTC()) {
		t.Fatal("fromUnixNano did not preserve zero and nonzero timestamps")
	}
	future := time.Now().UTC().Add(time.Hour)
	if got := nextTimestamp(future); !got.Equal(future.Add(time.Nanosecond)) {
		t.Fatalf("nextTimestamp(future) = %s", got)
	}
}

func ptrTime(value time.Time) *time.Time {
	return &value
}
