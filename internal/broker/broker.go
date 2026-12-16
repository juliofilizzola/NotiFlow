package broker

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/juliofilizzola/notiflow/internal/event"
)

var (
	ErrQueueFull = errors.New("broker: queue full")
	ErrClosed    = errors.New("broker: closed")
)

type Delivery struct {
	Event event.Event
	ack   func() error
	nack  func(requeue bool) error
}

func NewDelivery(e event.Event, ack func() error, nack func(requeue bool) error) Delivery {
	return Delivery{Event: e, ack: ack, nack: nack}
}

func (d Delivery) Ack() error              { return d.ack() }
func (d Delivery) Nack(requeue bool) error { return d.nack(requeue) }

type DeadLetter struct {
	Event     event.Event `json:"event"`
	Reason    string      `json:"reason"`
	Attempts  int         `json:"attempts"`
	Permanent bool        `json:"permanent"`
	FailedAt  time.Time   `json:"failed_at"`
}

// Memory is an in-process broker. Only new publishes are bounded by queueSize;
// a requeued delivery is already accepted, so Nack(true) never fails for lack of room.
// The pump goroutine owns the consumer channel and closes it only after Close and
// after every delivery has been acked or nacked, so Close drains in-flight work.
type Memory struct {
	mu       sync.RWMutex
	closed   bool
	intake   chan Delivery
	out      chan Delivery
	requeueC chan Delivery
	settleC  chan struct{}
	pumpDone chan struct{}
	dlq      chan DeadLetter
}

func NewMemory(queueSize, dlqSize int) *Memory {
	m := &Memory{
		intake:   make(chan Delivery, queueSize),
		out:      make(chan Delivery),
		requeueC: make(chan Delivery),
		settleC:  make(chan struct{}),
		pumpDone: make(chan struct{}),
		dlq:      make(chan DeadLetter, dlqSize),
	}
	go m.pump()
	return m
}

func (m *Memory) Publish(ctx context.Context, e event.Event) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrClosed
	}
	var d Delivery
	d = NewDelivery(e,
		func() error { m.settle(); return nil },
		func(requeue bool) error {
			if requeue {
				return m.requeue(d)
			}
			m.settle()
			return nil
		},
	)
	select {
	case m.intake <- d:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return ErrQueueFull
	}
}

// pump serves requeued deliveries first, then new ones, one at a time from intake
// so that intake capacity keeps applying backpressure to the API.
func (m *Memory) pump() {
	var pending []Delivery
	intake := m.intake
	inFlight := 0
	for {
		if intake == nil && len(pending) == 0 && inFlight == 0 {
			break
		}
		var in <-chan Delivery
		if len(pending) == 0 {
			in = intake
		}
		var out chan Delivery
		var head Delivery
		if len(pending) > 0 {
			out, head = m.out, pending[0]
		}
		select {
		case d, ok := <-in:
			if !ok {
				intake = nil
				continue
			}
			pending = append(pending, d)
			inFlight++
		case r := <-m.requeueC:
			pending = append(pending, r)
		case out <- head:
			pending = pending[1:]
		case <-m.settleC:
			inFlight--
		}
	}
	close(m.out)
	close(m.pumpDone)
}

func (m *Memory) requeue(d Delivery) error {
	select {
	case m.requeueC <- d:
		return nil
	case <-m.pumpDone:
		return ErrClosed
	}
}

func (m *Memory) settle() {
	select {
	case m.settleC <- struct{}{}:
	case <-m.pumpDone:
	}
}

func (m *Memory) Deliveries() <-chan Delivery { return m.out }

func (m *Memory) PublishDLQ(ctx context.Context, dl DeadLetter) error {
	select {
	case m.dlq <- dl:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return ErrQueueFull
	}
}

func (m *Memory) DeadLetters() <-chan DeadLetter { return m.dlq }

// Close stops new publishes. Deliveries already accepted are still handed out
// until they are settled; Deliveries is closed afterwards.
func (m *Memory) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.closed = true
		close(m.intake)
	}
}
