// Package kafkabroker implements broker.Broker on Apache Kafka with at-least-once delivery.
// Duplicates after a crash are absorbed by the idempotency store.
package kafkabroker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/juliofilizzola/notiflow/internal/broker"
	"github.com/juliofilizzola/notiflow/internal/event"
)

const (
	fetchRetryDelay = time.Second
	ioTimeout       = 5 * time.Second
	drainTimeout    = 10 * time.Second
	drainPoll       = 20 * time.Millisecond
	maxFetchBytes   = 1 << 20
)

type Config struct {
	Brokers  []string
	Topic    string
	DLQTopic string
	Group    string
}

// Broker publishes to Topic, consumes Topic as part of Group, and writes dead letters to DLQTopic.
// A delivery's offset is committed only when the worker acks it, or when requeue republishes it.
type Broker struct {
	cfg       Config
	log       *slog.Logger
	writer    *kafka.Writer
	dlq       *kafka.Writer
	reader    *kafka.Reader
	out       chan broker.Delivery
	cancel    context.CancelFunc
	fetchDone chan struct{}
	tracker   *offsetTracker
	closeOnce sync.Once
}

// New creates the topics it needs and fails fast when Kafka is unreachable at startup.
func New(cfg Config, log *slog.Logger) (*Broker, error) {
	if err := ensureTopics(cfg.Brokers, cfg.Topic, cfg.DLQTopic); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		cfg:    cfg,
		log:    log,
		writer: newWriter(cfg.Brokers, cfg.Topic),
		dlq:    newWriter(cfg.Brokers, cfg.DLQTopic),
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  cfg.Brokers,
			GroupID:  cfg.Group,
			Topic:    cfg.Topic,
			MinBytes: 1,
			MaxBytes: maxFetchBytes,
		}),
		out:       make(chan broker.Delivery),
		cancel:    cancel,
		fetchDone: make(chan struct{}),
		tracker:   newOffsetTracker(),
	}
	go b.fetchLoop(ctx)
	return b, nil
}

func newWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		BatchTimeout:           10 * time.Millisecond,
		AllowAutoTopicCreation: true,
	}
}

// Publish returns only after the broker has acknowledged the write (acks=all).
func (b *Broker) Publish(ctx context.Context, e event.Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	return b.writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.EventID), Value: body})
}

func (b *Broker) Deliveries() <-chan broker.Delivery { return b.out }

func (b *Broker) PublishDLQ(ctx context.Context, dl broker.DeadLetter) error {
	body, err := json.Marshal(dl)
	if err != nil {
		return fmt.Errorf("encode dead letter: %w", err)
	}
	key := dl.Event.EventID
	if key == "" {
		key = "undecodable" // poison messages have no event_id; the hash balancer needs a key
	}
	return b.dlq.WriteMessages(ctx, kafka.Message{Key: []byte(key), Value: body})
}

// Close stops fetching, waits up to drainTimeout for in-flight deliveries to settle,
// then closes the clients. Anything still unsettled is redelivered by Kafka.
func (b *Broker) Close() {
	b.closeOnce.Do(func() {
		b.cancel()
		<-b.fetchDone
		b.drain()
		for _, c := range []io.Closer{b.reader, b.writer, b.dlq} {
			if err := c.Close(); err != nil {
				b.log.Error("kafka close failed", "err", err)
			}
		}
	})
}

func (b *Broker) drain() {
	deadline := time.Now().Add(drainTimeout)
	for b.tracker.unsettled() > 0 && time.Now().Before(deadline) {
		time.Sleep(drainPoll)
	}
	if n := b.tracker.unsettled(); n > 0 {
		b.log.Warn("drain timeout, unsettled messages will be redelivered", "count", n)
	}
}

func (b *Broker) fetchLoop(ctx context.Context) {
	defer close(b.fetchDone)
	defer close(b.out)
	for {
		msg, err := b.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			b.log.Error("kafka fetch failed, retrying", "err", err)
			if !sleep(ctx, fetchRetryDelay) {
				return
			}
			continue
		}

		b.tracker.track(msg.Partition, msg.Offset)
		var e event.Event
		if err := json.Unmarshal(msg.Value, &e); err != nil {
			b.deadLetterPoison(ctx, msg, err)
			continue
		}
		select {
		case b.out <- b.delivery(msg, e):
		case <-ctx.Done():
			b.tracker.forget(msg.Partition, msg.Offset)
			return
		}
	}
}

// deadLetterPoison settles a message that cannot be decoded. If the DLQ write fails, the
// offset stays unsettled, so the message is retried after a restart instead of being lost.
func (b *Broker) deadLetterPoison(ctx context.Context, msg kafka.Message, cause error) {
	dl := broker.DeadLetter{
		Reason:    fmt.Sprintf("invalid payload: %v", cause),
		Permanent: true,
		FailedAt:  time.Now().UTC(),
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ioTimeout)
	defer cancel()
	if err := b.PublishDLQ(cctx, dl); err != nil {
		b.log.Error("poison message: dlq publish failed, will be redelivered", "err", err, "offset", msg.Offset)
		return
	}
	if err := b.settle(ctx, msg.Partition, msg.Offset); err != nil {
		b.log.Error("poison message: commit failed", "err", err, "offset", msg.Offset)
	}
}

func (b *Broker) delivery(msg kafka.Message, e event.Event) broker.Delivery {
	var once sync.Once
	var settleErr error
	settle := func() error {
		once.Do(func() { settleErr = b.settle(context.Background(), msg.Partition, msg.Offset) })
		return settleErr
	}
	ack := func() error { return settle() }
	nack := func(requeue bool) error {
		if !requeue {
			return settle()
		}
		// shortcut: requeue republishes to the tail of the topic, so order is not kept
		// and the original offset stays uncommitted if the republish fails.
		// upgrade: a retry topic with a delay, so requeue keeps the partition moving.
		ctx, cancel := context.WithTimeout(context.Background(), ioTimeout)
		defer cancel()
		if err := b.writer.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: msg.Value}); err != nil {
			return fmt.Errorf("requeue: %w", err)
		}
		return settle()
	}
	return broker.NewDelivery(e, ack, nack)
}

func (b *Broker) settle(ctx context.Context, part int, off int64) error {
	return b.tracker.settle(part, off, func(o int64) error {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ioTimeout)
		defer cancel()
		return b.reader.CommitMessages(cctx, kafka.Message{Topic: b.cfg.Topic, Partition: part, Offset: o})
	})
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
