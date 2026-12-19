package memory

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxManualContentBytes = 1 << 20
	maxManualValueBytes   = 1 << 20
	maxManualKeyBytes     = 256
	maxManualTags         = 32
	maxManualTagBytes     = 128
	maxSearchLimit        = 100
)

func authorizeRead(actor Actor) error {
	switch actor.Kind {
	case ActorOperator, ActorRun:
		return nil
	default:
		return fmt.Errorf("memory: actor cannot read memory: %w", ErrUnauthorized)
	}
}

func authorizeManagement(actor Actor) error {
	if actor.Kind != ActorOperator {
		return fmt.Errorf("memory: actor cannot manage memory: %w", ErrUnauthorized)
	}
	return nil
}

func normalizeManualInput(input ManualInput) (ManualInput, error) {
	if err := input.Scope.Validate(); err != nil {
		return ManualInput{}, err
	}
	if err := input.Category.Validate(); err != nil {
		return ManualInput{}, err
	}
	if input.Category == CategoryLegacy {
		return ManualInput{}, fmt.Errorf("memory: legacy items are import-only: %w", ErrInvalid)
	}
	input.Key = canonicalMemoryKey(input.Key)
	if len(input.Key) > maxManualKeyBytes {
		return ManualInput{}, fmt.Errorf("memory: key exceeds %d bytes: %w", maxManualKeyBytes, ErrInvalid)
	}
	if len(input.Content) > maxManualContentBytes || !utf8.ValidString(input.Content) {
		return ManualInput{}, fmt.Errorf("memory: content is invalid or too large: %w", ErrInvalid)
	}
	if len(input.Value) > maxManualValueBytes || (len(input.Value) > 0 && !json.Valid(input.Value)) {
		return ManualInput{}, fmt.Errorf("memory: value must be valid bounded JSON: %w", ErrInvalid)
	}
	if strings.TrimSpace(input.Content) == "" && len(input.Value) == 0 {
		return ManualInput{}, fmt.Errorf("memory: content or value is required: %w", ErrInvalid)
	}
	if len(input.Tags) > maxManualTags {
		return ManualInput{}, fmt.Errorf("memory: too many tags: %w", ErrInvalid)
	}
	input.Tags = append([]string(nil), input.Tags...)
	for i, tag := range input.Tags {
		tag = strings.TrimSpace(tag)
		if tag == "" || len(tag) > maxManualTagBytes || !utf8.ValidString(tag) {
			return ManualInput{}, fmt.Errorf("memory: tag %d is invalid: %w", i, ErrInvalid)
		}
		for _, char := range tag {
			if unicode.IsControl(char) {
				return ManualInput{}, fmt.Errorf("memory: tag %d contains a control character: %w", i, ErrInvalid)
			}
		}
		input.Tags[i] = tag
	}
	input.Value = bytes.Clone(input.Value)
	return input, nil
}

func canonicalMemoryKey(key string) string {
	return strings.ToLower(strings.Join(strings.Fields(strings.TrimSpace(key)), " "))
}

func validateSearchQuery(query SearchQuery) error {
	if query.Limit < 0 || query.Limit > maxSearchLimit {
		return fmt.Errorf("memory: search limit must be between 0 and %d: %w", maxSearchLimit, ErrInvalid)
	}
	for _, category := range query.Categories {
		if err := category.Validate(); err != nil {
			return err
		}
	}
	return nil
}
