//go:build memory_sqlite_smoke

package main

import (
	"fmt"
	"os"

	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func init() {
	path := os.Getenv("GOWORKER_MEMORY_SQLITE_SMOKE")
	if path == "" {
		return
	}
	if err := sqlite.RunSmoke(path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stdout, "SQLite open/write/rollback/reopen smoke passed")
}
