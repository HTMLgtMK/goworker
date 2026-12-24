package stdin

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestPagerOwnsInputAndMovesFiveRows(t *testing.T) {
	cfg := config.Default()
	f := NewStdinFrontend(engine.NewEngine(cfg, cfg.ToRuntime(), nil), &cfg.Frontend.Stdin)
	f.editor, _ = testLineEditor()
	f.stack.Push(f.editor)
	var out bytes.Buffer
	f.stream.out, f.stream.errOut = &out, &out
	list := model.PageList{Title: "Sessions", PageSize: 5}
	for i := 1; i <= 12; i++ {
		list.Rows = append(list.Rows, fmt.Sprintf("session-%02d", i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.paginate(ctx, list) }()
	waitPage := func(rangeHint string, offset int) string {
		t.Helper()
		for {
			f.uiMu.Lock()
			output := out.String()
			f.uiMu.Unlock()
			if strings.Contains(output[offset:], rangeHint) {
				return output[offset:]
			}
			select {
			case <-ctx.Done():
				t.Fatalf("missing %s: %s", rangeHint, output)
			case <-time.After(time.Millisecond):
			}
		}
	}
	page := waitPage("1–5 / 12", 0)
	if strings.Contains(page, "session-06") || !strings.Contains(page, "session-05") {
		t.Fatal(page)
	}
	offset := len(page)
	f.stack.dispatch(char('n'))
	page = waitPage("6–10 / 12", offset)
	if strings.Contains(page, "session-11") || strings.Contains(page, "session-05") || !strings.Contains(page, "session-10") {
		t.Fatal(page)
	}
	offset += len(page)
	f.stack.dispatch(char('n'))
	page = waitPage("11–12 / 12", offset)
	if strings.Contains(page, "session-10") || !strings.Contains(page, "session-12") {
		t.Fatal(page)
	}
	offset += len(page)
	f.stack.dispatch(char('b'))
	page = waitPage("6–10 / 12", offset)
	if strings.Contains(page, "session-11") || !strings.Contains(page, "session-06") {
		t.Fatal(page)
	}
	// Non-navigation keys and Enter don't reach the underlying LineEditor.
	f.stack.dispatch(char('x'))
	f.stack.dispatch(key(KeyEnter))
	f.stack.dispatch(char('q'))
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("pager stuck")
	}
	if f.stack.Top() != f.editor || len(f.editor.keyCh) != 0 {
		t.Fatal("pager leaked input or stack entry")
	}
}
