package projection

import (
	"encoding/json"
	"testing"
)

func TestProjectStatementAllowsOnlyExactTrustedUserPreferences(t *testing.T) {
	for _, tc := range []struct {
		name      string
		role      string
		trusted   bool
		sensitive bool
		text      string
		want      string
		ok        bool
	}{
		{name: "English", role: "user", trusted: true, text: "Please respond in English.", want: "en", ok: true},
		{name: "Chinese with normalized case and spaces", role: "user", trusted: true, text: "  PLEASE RESPOND IN CHINESE  ", want: "zh", ok: true},
		{name: "untrusted", role: "user", text: "Please respond in English."},
		{name: "assistant role", role: "assistant", trusted: true, text: "Please respond in English."},
		{name: "sensitive", role: "user", trusted: true, sensitive: true, text: "Please respond in English."},
		{name: "free text", role: "user", trusted: true, text: "I mentioned English, but do not save a preference."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fact, ok := ProjectStatement("alias-1", tc.role, tc.trusted, tc.sensitive, tc.text)
			if ok != tc.ok {
				t.Fatalf("ProjectStatement() ok = %t, want %t", ok, tc.ok)
			}
			if !ok {
				return
			}
			if fact != (Fact{Alias: "alias-1", Kind: KindPreference, Field: FieldResponseLanguage, Value: tc.want, AssertionType: AssertionStatement}) {
				t.Fatalf("ProjectStatement() = %+v", fact)
			}
		})
	}
}

func TestProjectTaskAllowsOnlyTrustedPublicTaskStates(t *testing.T) {
	for _, tc := range []struct {
		name             string
		kind, state      string
		trusted          bool
		sensitive        bool
		hasPrivateFields bool
		want             string
		ok               bool
	}{
		{name: "open", kind: "task_state", state: "open", trusted: true, want: "open", ok: true},
		{name: "closed", kind: "task_state", state: "closed", trusted: true, want: "closed", ok: true},
		{name: "untrusted", kind: "task_state", state: "open"},
		{name: "sensitive", kind: "task_state", state: "open", trusted: true, sensitive: true},
		{name: "private fields", kind: "task_state", state: "open", trusted: true, hasPrivateFields: true},
		{name: "unsupported kind", kind: "task_title", state: "open", trusted: true},
		{name: "unsupported state", kind: "task_state", state: "secret", trusted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fact, ok := ProjectTask("task-1", tc.kind, tc.state, tc.trusted, tc.sensitive, tc.hasPrivateFields)
			if ok != tc.ok {
				t.Fatalf("ProjectTask() ok = %t, want %t", ok, tc.ok)
			}
			if !ok {
				return
			}
			if fact != (Fact{Alias: "task-1", Kind: KindTask, Field: FieldTaskState, Value: tc.want, AssertionType: AssertionStatement}) {
				t.Fatalf("ProjectTask() = %+v", fact)
			}
		})
	}
}

func TestValidAssertionChecksTypedValuesAndStatementKind(t *testing.T) {
	for _, tc := range []struct {
		name          string
		kind, field   string
		assertionType string
		value         string
		want          string
		ok            bool
	}{
		{name: "English preference", kind: KindPreference, field: FieldResponseLanguage, assertionType: AssertionStatement, value: `"en"`, want: "en", ok: true},
		{name: "Chinese preference", kind: KindPreference, field: FieldResponseLanguage, assertionType: AssertionStatement, value: `"zh"`, want: "zh", ok: true},
		{name: "open task", kind: KindTask, field: FieldTaskState, assertionType: AssertionStatement, value: `"open"`, want: "open", ok: true},
		{name: "closed task", kind: KindTask, field: FieldTaskState, assertionType: AssertionStatement, value: `"closed"`, want: "closed", ok: true},
		{name: "inferred assertion", kind: KindPreference, field: FieldResponseLanguage, assertionType: "inferred", value: `"en"`},
		{name: "malformed json", kind: KindPreference, field: FieldResponseLanguage, assertionType: AssertionStatement, value: `"en" trailing`},
		{name: "non-string value", kind: KindPreference, field: FieldResponseLanguage, assertionType: AssertionStatement, value: `true`},
		{name: "invalid language", kind: KindPreference, field: FieldResponseLanguage, assertionType: AssertionStatement, value: `"fr"`},
		{name: "wrong preference field", kind: KindPreference, field: "profile_secret", assertionType: AssertionStatement, value: `"en"`},
		{name: "invalid task state", kind: KindTask, field: FieldTaskState, assertionType: AssertionStatement, value: `"pending"`},
		{name: "unknown kind", kind: "other", field: FieldTaskState, assertionType: AssertionStatement, value: `"open"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ValidAssertion(tc.kind, tc.field, tc.assertionType, json.RawMessage(tc.value))
			if ok != tc.ok || got != tc.want {
				t.Fatalf("ValidAssertion() = (%q, %t), want (%q, %t)", got, ok, tc.want, tc.ok)
			}
		})
	}
}
