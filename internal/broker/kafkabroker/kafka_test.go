package kafkabroker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/juliofilizzola/notiflow/internal/broker"
	"github.com/juliofilizzola/notiflow/internal/event"
)

// Runs only when NOTIFLOW_TEST_KAFKA_BROKERS is set, e.g. localhost:9092 after `docker compose up -d kafka`.
func testBroker(t *testing.T) *Broker {
	t.Helper()
	addrs := os.Getenv("NOTIFLOW_TEST_KAFKA_BROKERS")
	if addrs == "" {
		t.Skip("set NOTIFLOW_TEST_KAFKA_BROKERS to run the Kafka integration tests")
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	cfg := Config{
		Brokers:  strings.Split(addrs, ","),
		Topic:    "test-notifications-" + suffix,
		DLQTopic: "test-dlq-" + suffix,
		Group:    "test-group-" + suffix,
	}
	b, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("new kafka broker: %v", err)
	}
	t.Cleanup(b.Close)
	return b
}

func testEvent(id string) event.Event {
	return event.Event{EventID: id, UserID: "u1", Type: "welcome", Channel: event.ChannelEmail, ReceivedAt: time.Now().UTC()}
}

func receiveWithin(t *testing.T, b *Broker, d time.Duration) broker.Delivery {
	t.Helper()
	select {
	case del, ok := <-b.Deliveries():
		if !ok {
			t.Fatal("deliveries closed")
		}
		return del
	case <-time.After(d):
		t.Fatal("timed out waiting for a delivery")
	}
	return broker.Delivery{}
}

func TestPublishConsumeAck(t *testing.T) {
	b := testBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := b.Publish(ctx, testEvent("evt-ack")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	d := receiveWithin(t, b, 60*time.Second)
	if d.Event.EventID != "evt-ack" {
		t.Fatalf("event_id = %q, want evt-ack", d.Event.EventID)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("ack: %v", err)
	}
}

func TestRequeueRedelivers(t *testing.T) {
	b := testBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := b.Publish(ctx, testEvent("evt-requeue")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	first := receiveWithin(t, b, 60*time.Second)
	if err := first.Nack(true); err != nil {
		t.Fatalf("requeue: %v", err)
	}
	again := receiveWithin(t, b, 60*time.Second)
	if again.Event.EventID != "evt-requeue" {
		t.Fatalf("redelivered event_id = %q, want evt-requeue", again.Event.EventID)
	}
	if err := again.Ack(); err != nil {
		t.Fatalf("ack: %v", err)
	}
}

func TestPublishDLQ(t *testing.T) {
	b := testBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	dl := broker.DeadLetter{Event: testEvent("evt-dead"), Reason: "test", Attempts: 3, Permanent: true, FailedAt: time.Now().UTC()}
	if err := b.PublishDLQ(ctx, dl); err != nil {
		t.Fatalf("dlq publish: %v", err)
	}
}
