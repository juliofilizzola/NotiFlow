package broker

import (
	"context"
	"testing"
	"time"

	"github.com/juliofilizzola/notiflow/internal/event"
)

const recvTimeout = 2 * time.Second

func newEvent(id string) event.Event {
	return event.Event{EventID: id, UserID: "u1", Type: "t", Channel: event.ChannelEmail}
}

func receive(t *testing.T, m *Memory) Delivery {
	t.Helper()
	select {
	case d, ok := <-m.Deliveries():
		if !ok {
			t.Fatal("deliveries closed too early")
		}
		return d
	case <-time.After(recvTimeout):
		t.Fatal("timed out waiting for delivery")
	}
	return Delivery{}
}

func TestRequeueWhenQueueFullKeepsMessage(t *testing.T) {
	m := NewMemory(1, 1)
	defer m.Close()
	ctx := context.Background()

	if err := m.Publish(ctx, newEvent("a")); err != nil {
		t.Fatal(err)
	}
	a := receive(t, m)
	if err := m.Publish(ctx, newEvent("b")); err != nil {
		t.Fatal(err)
	}

	if err := a.Nack(true); err != nil {
		t.Fatalf("requeue with full intake lost the message: %v", err)
	}
	// Redelivery order is not guaranteed; both messages must come out.
	got := map[string]bool{}
	for range 2 {
		got[receive(t, m).Event.EventID] = true
	}
	if !got["a"] || !got["b"] {
		t.Fatalf("delivered %v, want both a and b", got)
	}
}

func TestRequeueAfterCloseIsDrained(t *testing.T) {
	m := NewMemory(10, 1)
	ctx := context.Background()

	if err := m.Publish(ctx, newEvent("a")); err != nil {
		t.Fatal(err)
	}
	a := receive(t, m)
	m.Close()

	if err := a.Nack(true); err != nil {
		t.Fatalf("requeue after Close lost the message: %v", err)
	}
	again := receive(t, m)
	if again.Event.EventID != "a" {
		t.Fatalf("got %q, want a", again.Event.EventID)
	}
	if err := again.Ack(); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-m.Deliveries():
		if ok {
			t.Fatal("expected deliveries closed after everything was settled")
		}
	case <-time.After(recvTimeout):
		t.Fatal("deliveries not closed after drain")
	}
}

func TestPublishAfterCloseFails(t *testing.T) {
	m := NewMemory(1, 1)
	m.Close()
	if err := m.Publish(context.Background(), newEvent("a")); err != ErrClosed {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}

func TestAckSettlesWithoutRequeue(t *testing.T) {
	m := NewMemory(1, 1)
	ctx := context.Background()

	if err := m.Publish(ctx, newEvent("a")); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, m).Ack(); err != nil {
		t.Fatal(err)
	}
	m.Close()
	select {
	case _, ok := <-m.Deliveries():
		if ok {
			t.Fatal("acked message should not be redelivered")
		}
	case <-time.After(recvTimeout):
		t.Fatal("deliveries not closed after ack and Close")
	}
}
