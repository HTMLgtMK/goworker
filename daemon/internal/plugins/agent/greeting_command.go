package service

import (
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const greetingUsage = `Usage: /greeting [locale] [timezone] [cwd]
Preview a freshly generated welcome without creating or updating a Session.
Default: terminal locale, local timezone, global/unscoped memory.
Example: /greeting zh-CN Asia/Shanghai
Example: /greeting zh-CN Asia/Shanghai /path/to/project
`

// handleGreeting is a local CLI preview over the same independent draft
// generation surface as ACP. It never binds or claims the result for a Session.
func (p *AgentPlugin) handleGreeting(ctx *model.Context) error {
	if ctx == nil || ctx.Ctx == nil {
		return fmt.Errorf("greeting: local CLI context required")
	}
	clientID := agentcontrol.CLISecurityClientIDFromCtx(ctx.Ctx)
	if clientID == "" || agentcontrol.BindingFromCtx(ctx.Ctx) == nil {
		return fmt.Errorf("greeting: local CLI context required")
	}
	args := ctx.Args
	if len(args) == 1 && (args[0] == "help" || args[0] == "-h" || args[0] == "--help") {
		ctx.Writer(greetingUsage)
		return nil
	}
	if !p.SessionGreetingAvailable() {
		return fmt.Errorf("greeting: session persistence unavailable")
	}
	req := model.DraftGreetingRequest{
		DraftID:  "draft_" + rand.Text(),
		Locale:   terminalGreetingLocale(),
		Timezone: time.Local.String(),
	}
	if len(args) > 0 {
		req.Locale = args[0]
	}
	if len(args) > 1 {
		req.Timezone = args[1]
	}
	if len(args) > 2 {
		// Engine.Eval tokenizes with strings.Fields. Treat the remaining text
		// as the single workspace path, including spaces in a local directory.
		req.CWD = strings.Join(args[2:], " ")
	}
	if len(req.Locale) > 40 || len(req.Timezone) > 128 || len(req.CWD) > 4096 {
		return fmt.Errorf("greeting: invalid locale, timezone or cwd")
	}
	id, value, err := p.GenerateDraftGreeting(ctx.Ctx, clientID, req)
	if err != nil {
		return err
	}
	// A preview is deliberately not claimable. Release its temporary cache
	// entry even when the command is cancelled after generation.
	defer p.greetings.DiscardUnclaimed(clientID, id)
	if err := ctx.Ctx.Err(); err != nil {
		return err
	}
	var out strings.Builder
	fmt.Fprintf(&out, "\nGreeting [%s · %s]\n", greetingPreviewText(value.Source), value.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(&out, "%s\n", greetingPreviewText(value.Text))
	if len(value.Suggestions) > 0 {
		out.WriteString("\nSuggestions:\n")
		for i, suggestion := range value.Suggestions {
			fmt.Fprintf(&out, "  %d. %s\n", i+1, greetingPreviewText(suggestion))
		}
	}
	fmt.Fprintf(&out, "\nPreview ID: %s\n", greetingPreviewText(id))
	ctx.Writer(out.String())
	return nil
}

// The CLI follows the host's locale when not specified. POSIX locale aliases
// such as zh_CN.UTF-8 are converted to the locale form used by ACP.
func terminalGreetingLocale() string {
	for _, key := range []string{"LC_ALL", "LC_MESSAGES", "LANG"} {
		value := strings.TrimSpace(os.Getenv(key))
		if value == "" {
			continue
		}
		if i := strings.IndexAny(value, ".@"); i >= 0 {
			value = value[:i]
		}
		if value == "" || value == "C" || value == "POSIX" || len(value) > 40 {
			return "en"
		}
		return strings.ReplaceAll(value, "_", "-")
	}
	return "en"
}

// Treat the model result as data; terminal escape/control characters must
// never be interpreted as commands by the terminal.
func greetingPreviewText(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, text)
}
