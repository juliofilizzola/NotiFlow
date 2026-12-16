package broker

import (
	"context"

	"github.com/juliofilizzola/notiflow/internal/event"
)

// Broker is the transport the API and the worker pool depend on.
// Implementations: kafkabroker (default) and Memory (dev and tests).
type Broker interface {
	Publish(ctx context.Context, e event.Event) error
	Deliveries() <-chan Delivery
	PublishDLQ(ctx context.Context, dl DeadLetter) error
	// Close stops intake and returns once in-flight deliveries are settled or the drain times out.
	Close()
}

var _ Broker = (*Memory)(nil)
