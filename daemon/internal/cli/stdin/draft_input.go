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
	if !isAgentPromptCommand(fields[0]) {
		return false
	}
	return len(fields) > 1
}

// isAgentPromptCommand reports whether token is the /agent command or one of
// its aliases. Prompt text stripping must not treat arbitrary leading-slash
// input (e.g. "/tmp/foo ...") as a command prefix.
func isAgentPromptCommand(token string) bool {
	return token == "/agent" || token == "/ai" || token == "/llm"
}
