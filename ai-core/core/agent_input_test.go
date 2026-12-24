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
