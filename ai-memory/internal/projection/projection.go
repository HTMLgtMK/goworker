package projection

import (
	"encoding/json"
	"strings"
)

const (
	KindPreference        = "preference"
	KindTask              = "task"
	FieldResponseLanguage = "response_language"
	FieldTaskState        = "task_state"
	AssertionStatement    = "statement"
)

type Fact struct {
	Alias         string `json:"alias"`
	Kind          string `json:"kind"`
	Field         string `json:"field"`
	Value         string `json:"value"`
	AssertionType string `json:"assertion_type"`
}

func ProjectStatement(alias, role string, trusted, sensitive bool, text string) (Fact, bool) {
	if !trusted || sensitive || role != "user" {
		return Fact{}, false
	}

	value, ok := exactResponseLanguage(text)
	if !ok {
		return Fact{}, false
	}
	return Fact{
		Alias: alias, Kind: KindPreference, Field: FieldResponseLanguage,
		Value: value, AssertionType: AssertionStatement,
	}, true
}

func ProjectTask(alias, kind, state string, trusted, sensitive, hasPrivateFields bool) (Fact, bool) {
	if !trusted || sensitive || hasPrivateFields || kind != "task_state" {
		return Fact{}, false
	}
	switch state {
	case "open", "closed":
		return Fact{
			Alias: alias, Kind: KindTask, Field: FieldTaskState,
			Value: state, AssertionType: AssertionStatement,
		}, true
	default:
		return Fact{}, false
	}
}

func ValidTypedValue(kind, field, value string) bool {
	switch {
	case kind == KindPreference && field == FieldResponseLanguage:
		return value == "en" || value == "zh"
	case kind == KindTask && field == FieldTaskState:
		return value == "open" || value == "closed"
	default:
		return false
	}
}

func ValidAssertion(kind, field, assertionType string, value json.RawMessage) (string, bool) {
	if assertionType != AssertionStatement {
		return "", false
	}
	var decoded string
	if err := json.Unmarshal(value, &decoded); err != nil {
		return "", false
	}
	if !ValidTypedValue(kind, field, decoded) {
		return "", false
	}
	return decoded, true
}

func exactResponseLanguage(text string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(text)) {
	case "please respond in english.", "please respond in english":
		return "en", true
	case "please respond in chinese.", "please respond in chinese":
		return "zh", true
	default:
		return "", false
	}
}
