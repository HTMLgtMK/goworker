package core

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestAgentInputRoundTripAndSnapshot(t *testing.T) {
	input := AgentInput{
		Metadata: InputMetadata{Source: "event", SourceID: "source", RequestID: "occurrence"},
		Content:  []ContentBlock{TextBlock(" first "), TextBlock("second ")},
	}
	snapshot := input.Snapshot()
	input.Metadata.SourceID = "other"
	input.Content[0].Text = "changed"
	if snapshot.Metadata.SourceID != "source" {
		t.Fatal(snapshot.Metadata)
	}
	text, err := snapshot.PlainText()
	if err != nil || text != "first \nsecond" {
		t.Fatalf("text = %q, err = %v", text, err)
	}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var restored AgentInput
	if err := json.Unmarshal(payload, &restored); err != nil || !reflect.DeepEqual(snapshot, restored) {
		t.Fatalf("RESTORE: %+v %v", restored, err)
	}
	if got := (AgentInput{}).Snapshot().Metadata.Source; got != InputSourceUser {
		t.Fatal(got)
	}
}

func TestAgentInputRejectsUnsupportedContentWithoutPartialText(t *testing.T) {
	input := TextInput("execute only if complete")
	input.Content = append(input.Content, ContentBlock{Type: "image"})
	if text, err := input.PlainText(); text != "" || err == nil {
		t.Fatalf("partial prompt: %q, %v", text, err)
	}
}

func TestMessageInputMetadataExcludedFromModelJSON(t *testing.T) {
	message := Message{Role: "user", Content: "prompt"}
	baseline := EstimateTokens([]Message{message})
	message.InputMetadata = &InputMetadata{Source: "event", SourceID: "source", RequestID: "request"}
	data, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields["input_metadata"] != nil || fields["custom"] != nil {
		t.Fatalf("host metadata leaked into model message JSON: %s", data)
	}
	if got := EstimateTokens([]Message{message}); got != baseline {
		t.Fatalf("host metadata changed token estimate: %d vs %d", got, baseline)
	}
}
