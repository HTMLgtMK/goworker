package sqlite

import (
	"errors"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestValidateManualInputRejectsUnsupportedScopeAndLegacyCategory(t *testing.T) {
	for _, input := range []memory.ManualInput{
		{Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeProject, ID: "project-a"}},
		{Category: memory.Category("unknown"), Scope: memory.Scope{Kind: memory.ScopeGlobal}},
		{Category: memory.CategoryLegacy, Scope: memory.Scope{Kind: memory.ScopeGlobal}},
	} {
		if err := validateManualInput(input); err == nil {
			t.Errorf("validateManualInput(%+v) succeeded", input)
		}
	}
	if err := validateManualInput(memory.ManualInput{Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}}); err != nil {
		t.Fatal(err)
	}
	if err := validateManualInput(memory.ManualInput{Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeProject, ID: "project-a"}}); !errors.Is(err, memory.ErrUnsupportedScope) {
		t.Fatalf("unsupported scope error = %v", err)
	}
}
