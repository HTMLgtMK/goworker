//go:build memory_sqlite_smoke

package mobile

import "github.com/tinguo/goworker/ai-memory/store/sqlite"

// MemorySQLiteSmoke runs the storage probe at a path supplied by the Android test harness.
func MemorySQLiteSmoke(path string) error {
	return sqlite.RunSmoke(path)
}
