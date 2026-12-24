package core

import (
	"fmt"
	"slices"
	"strings"
)

// AgentInput is the immutable-by-convention payload of one turn, independent of
// its submission source, session admission and execution options. Hosts snapshot
// it at admission; queues can serialize it without retaining runtime callbacks.
type AgentInput struct {
	Metadata InputMetadata  `json:"metadata"`
	Content  []ContentBlock `json:"content"`
}

// InputMetadata describes the provenance of an input, not execution authority.
// Source-specific correlation is supplied by the host, never by model content.
type InputMetadata struct {
	Source    string `json:"source"`
	SourceID  string `json:"source_id,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}

const InputSourceUser = "user"

// InputMetadataKey is the provider-independent provenance on the stored user
// Message. Providers continue to choose their own wire representation.
const InputMetadataKey = "x-goworker.input"

type ContentBlockType string

const ContentBlockText ContentBlockType = "text"

// ContentBlock is a typed input part. Only text is supported by the current
// Message/provider pipeline. Extend the block types and projection together
// when adding multimodal support; unsupported types are rejected, not dropped.
type ContentBlock struct {
	Type ContentBlockType `json:"type"`
	Text string           `json:"text,omitempty"`
}

func TextBlock(text string) ContentBlock {
	return ContentBlock{Type: ContentBlockText, Text: text}
}

// TextInput is a convenience constructor, not another execution API.
func TextInput(text string) AgentInput {
	return AgentInput{Metadata: InputMetadata{Source: InputSourceUser}, Content: []ContentBlock{TextBlock(text)}}
}

// Snapshot detaches the content slice from the caller and defaults omitted
// provenance to user. Call before asynchronous admission or processing.
func (in AgentInput) Snapshot() AgentInput {
	in.Content = slices.Clone(in.Content)
	if in.Metadata.Source == "" {
		in.Metadata.Source = InputSourceUser
	}
	return in
}

// PlainText is the current text-only projection, preserving block order and
// the historical ACP newline joining semantics. Reject unsupported blocks
// atomically instead of silently executing a partial prompt.
func (in AgentInput) PlainText() (string, error) {
	var b strings.Builder
	for i, block := range in.Content {
		switch block.Type {
		case ContentBlockText:
			if b.Len() != 0 {
				b.WriteByte('\n')
			}
			b.WriteString(block.Text)
		default:
			return "", fmt.Errorf("agent input: unsupported content block %d type %q", i, block.Type)
		}
	}
	return strings.TrimSpace(b.String()), nil
}
