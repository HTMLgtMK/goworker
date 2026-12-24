package scheduler

import (
	"strings"
	"testing"
	"time"
)

func TestOnceTriggerValidation(t *testing.T) {
	now := time.Date(2026, 12, 24, 17, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
	for _, tt := range []struct {
		name      string
		trigger   Trigger
		wantError string
	}{
		{"missing at", Trigger{Type: "once"}, "requires trigger.at"},
		{"past at", Trigger{Type: "once", At: now.Add(-time.Minute)}, "now=2026-12-24T17:00:00+08:00"},
		{"exact now", Trigger{Type: "once", At: now}, "must be in the future"},
		{"redundant timezone", Trigger{Type: "once", At: now.Add(time.Minute), Timezone: "Asia/Shanghai"}, ""},
		{"UTC at with local timezone", Trigger{Type: "once", At: now.Add(time.Minute).UTC(), Timezone: "Asia/Shanghai"}, ""},
		{"invalid timezone", Trigger{Type: "once", At: now.Add(time.Minute), Timezone: "No/SuchZone"}, "invalid trigger.timezone"},
		{"redundant expression", Trigger{Type: "once", At: now.Add(time.Minute), Expression: "0 8 * * *"}, "must not include"},
		{"future with offset", Trigger{Type: "once", At: now.Add(time.Minute)}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := (Definition{Name: "reminder", Prompt: "remind me", SessionID: "session", Trigger: tt.trigger}).normalized(now)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("error = %v, want %q", err, tt.wantError)
				}
				return
			}
			if err != nil || !got.Trigger.At.Equal(tt.trigger.At) || got.Trigger.At.Location() != time.UTC || got.Trigger.Timezone != "" {
				t.Fatalf("normalized=%+v, error=%v", got, err)
			}
		})
	}
}
