package stdin

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// pageConsumer owns navigation input for the duration of a paged list. It does
// not edit the prompt buffer, add to the input history, or submit Agent input.
type pageConsumer struct {
	actions chan rune
}

func (p *pageConsumer) Consume(ev KeyEvent) bool {
	switch ev.Type {
	case KeyEsc, KeyCtrlC:
		return false // common cancellation watcher
	case KeyChar:
		r := unicode.ToLower(ev.Rune)
		if r == 'n' || r == 'b' || r == 'q' {
			select {
			case p.actions <- r:
			default: // repeated keys must not block the decoder
			}
		}
	}
	return true // including Enter: it is never a prompt
}

func (f *StdinFrontend) paginate(ctx context.Context, list model.PageList) error {
	if len(list.Rows) == 0 {
		return nil
	}
	if list.PageSize <= 0 {
		return fmt.Errorf("page size must be positive")
	}
	p := &pageConsumer{actions: make(chan rune, 16)}
	f.stack.Push(p)
	defer f.stack.Pop()
	// Waiting for navigation is not Agent work; release the transient bar.
	f.withTerminal(func() {
		f.stream.finish()
		f.sb.Publish(runtimeconfig.EventPhase, runtimeconfig.PhaseEvent{Kind: runtimeconfig.PhaseEnd})
	})
	page, last := 0, (len(list.Rows)-1)/list.PageSize
	for {
		from := page * list.PageSize
		to := min(from+list.PageSize, len(list.Rows))
		var out strings.Builder
		fmt.Fprintf(&out, "\n%s  [%d–%d / %d; page %d/%d]\n", list.Title, from+1, to, len(list.Rows), page+1, last+1)
		for _, row := range list.Rows[from:to] {
			out.WriteString(row + "\n")
		}
		if page == last && list.Footer != "" {
			out.WriteString(list.Footer + "\n")
		}
		out.WriteString("[n] next  [b] back  [q] quit\n")
		f.Write(out.String())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case action := <-p.actions:
			switch action {
			case 'q':
				return nil
			case 'n':
				page = min(page+1, last)
			case 'b':
				page = max(page-1, 0)
			}
		}
	}
}
