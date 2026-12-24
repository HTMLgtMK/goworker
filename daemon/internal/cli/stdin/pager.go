package stdin

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/rivo/uniseg"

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
		out.WriteString(renderPageTable(list, from, to, f.Width()))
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

// Lay out the snapshot once per render using display-cell widths, rather than
// bytes or runes. This keeps columns stable across pages and adapts to resizes.
// Only columns explicitly marked with MaxWidth may shrink; IDs remain copyable.
func renderPageTable(list model.PageList, from, to, terminalWidth int) string {
	if terminalWidth <= 0 {
		terminalWidth = 80
	}
	clean := func(s string) string {
		return strings.Join(strings.Fields(terminalText(s)), " ")
	}
	widths := make([]int, len(list.Columns))
	for i, col := range list.Columns {
		widths[i] = uniseg.StringWidth(clean(col.Header))
		for _, row := range list.Rows {
			if i < len(row) {
				widths[i] = max(widths[i], uniseg.StringWidth(clean(row[i])))
			}
		}
		if col.MaxWidth > 0 {
			widths[i] = min(widths[i], col.MaxWidth)
		}
		if widths[i] == 0 {
			widths[i] = 1
		}
	}
	// Reserve one cell to avoid wrapping at the right edge of the terminal.
	occupied := max(0, 2*(len(widths)-1))
	for _, w := range widths {
		occupied += w
	}
	for i, col := range list.Columns {
		if col.MaxWidth > 0 && occupied >= terminalWidth {
			reduce := min(widths[i]-1, occupied-terminalWidth+1)
			widths[i] -= reduce
			occupied -= reduce
		}
	}
	var out strings.Builder
	writeRow := func(row []string) {
		for i, w := range widths {
			if i > 0 {
				out.WriteString("  ")
			}
			value := ""
			if i < len(row) {
				value = clean(row[i])
			}
			value = truncateVisible(value, w)
			out.WriteString(value)
			if i < len(widths)-1 {
				out.WriteString(strings.Repeat(" ", w-uniseg.StringWidth(value)))
			}
		}
		out.WriteByte('\n')
	}
	headers := make([]string, len(list.Columns))
	for i, c := range list.Columns {
		headers[i] = c.Header
	}
	writeRow(headers)
	if len(widths) > 0 {
		out.WriteString(strings.Repeat("-", occupied) + "\n")
	}
	for _, row := range list.Rows[from:to] {
		writeRow(row)
	}
	return out.String()
}
