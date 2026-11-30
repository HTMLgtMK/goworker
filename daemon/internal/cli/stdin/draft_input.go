package stdin

import "strings"

// isDraftPrompt reports whether submitted input contains a message for the agent.
// Commands other than /agent (including aliases) are session-neutral until their
// handlers explicitly decide otherwise.
func isDraftPrompt(input string) bool {
	fields := strings.Fields(input)
	if len(fields) == 0 {
		return false
	}
	if !strings.HasPrefix(fields[0], "/") {
		return true
	}
	if fields[0] != "/agent" && fields[0] != "/ai" && fields[0] != "/llm" {
		return false
	}
	return len(fields) > 1
}
