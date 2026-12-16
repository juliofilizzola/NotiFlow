package sender

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/juliofilizzola/notiflow/internal/event"
	"github.com/juliofilizzola/notiflow/internal/retry"
)

var testEvent = event.Event{EventID: "e1", UserID: "u1", Type: "t", Channel: event.ChannelSMS}

func silentLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestRouterUnknownChannelIsPermanent(t *testing.T) {
	err := Router{}.Send(context.Background(), testEvent)
	if err == nil || !retry.IsPermanent(err) {
		t.Fatalf("err = %v, want a permanent error", err)
	}
}

func TestRouterDispatchesByChannel(t *testing.T) {
	r := Router{event.ChannelSMS: Simulated{Name: "sms", Log: silentLog()}}
	if err := r.Send(context.Background(), testEvent); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSimulatedOutcomes(t *testing.T) {
	cases := []struct {
		name          string
		transient     float64
		permanent     float64
		wantErr       bool
		wantPermanent bool
	}{
		{"success", 0, 0, false, false},
		{"always transient", 1, 0, true, false},
		{"always permanent", 0, 1, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := Simulated{Name: "p", TransientFailureRate: c.transient, PermanentFailureRate: c.permanent, Log: silentLog()}
			err := s.Send(context.Background(), testEvent)
			if (err != nil) != c.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, c.wantErr)
			}
			if err != nil && retry.IsPermanent(err) != c.wantPermanent {
				t.Fatalf("permanent = %v, want %v", retry.IsPermanent(err), c.wantPermanent)
			}
		})
	}
}

func TestSimulatedHonorsContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := Simulated{Name: "p", Latency: time.Hour, Log: silentLog()}
	if err := s.Send(ctx, testEvent); err != context.Canceled {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
