//go:build linux

package memory

import (
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestInstructionContextRejectsFIFO(t *testing.T) {
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, "AGENTS.md"), 0600); err != nil {
		t.Skipf("FIFO unavailable: %v", err)
	}
	got := make(chan InstructionContext, 1)
	go func() {
		got <- ReadInstructionContext(dir, dir, dir, Cap{})
	}()
	select {
	case value := <-got:
		if value.AgentInstructions != "" {
			t.Fatalf("FIFO was used as instructions: %q", value.AgentInstructions)
		}
	case <-time.After(time.Second):
		t.Fatal("special file blocked context loading")
	}
}
