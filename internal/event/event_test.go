package event

import (
	"strings"
	"testing"
)

func valid() Event {
	return Event{EventID: "e1", UserID: "u1", Type: "welcome", Channel: ChannelEmail}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Event)
		wantErr string
	}{
		{"valid", func(*Event) {}, ""},
		{"blank event id", func(e *Event) { e.EventID = "   " }, "event_id is required"},
		{"blank user id", func(e *Event) { e.UserID = "" }, "user_id is required"},
		{"event id too long", func(e *Event) { e.EventID = strings.Repeat("x", maxIDLength+1) }, "event_id must be at most 128 characters"},
		{"blank type", func(e *Event) { e.Type = " " }, "type is required"},
		{"unknown channel", func(e *Event) { e.Channel = "fax" }, "channel must be one of"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := valid()
			c.mutate(&e)
			err := e.Validate()
			if c.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, c.wantErr)
			}
		})
	}
}

func TestValidateReportsEveryViolation(t *testing.T) {
	err := Event{}.Validate()
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"event_id is required", "user_id is required", "type is required", "channel must be one of"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err, want)
		}
	}
}

func TestChannelValid(t *testing.T) {
	for _, c := range []Channel{ChannelEmail, ChannelSMS, ChannelPush} {
		if !c.Valid() {
			t.Errorf("%q should be valid", c)
		}
	}
	if Channel("").Valid() || Channel("EMAIL").Valid() {
		t.Error("empty and differently-cased channels must be invalid")
	}
}
