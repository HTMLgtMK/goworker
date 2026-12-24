package stdin

import "testing"

func TestIsDraftPrompt(t *testing.T) {
	tests := []struct {
		input string
		want  bool
	}{
		{"", false},
		{"  ", false},
		{"hello", true},
		{" /agent hello ", true},
		{"/ai hello", true},
		{"/llm hello", true},
		{"/agent", false},
		{"/ai", false},
		{"/llm", false},
		{"/agent  fix it", true},
		{"/ai fix it", true},
		{"/llm fix it", true},
		{"/new", false},
		{"/resume", false},
		{"/resume session_id", false},
		{"/history", false},
		{"/history help", false},
		{"/help", false},
		{"/model help", false},
		{"/unknown text", false},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			if got := isDraftPrompt(tt.input); got != tt.want {
				t.Errorf("isDraftPrompt(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}
