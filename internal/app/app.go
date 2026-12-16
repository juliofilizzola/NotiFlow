package app

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/juliofilizzola/notiflow/internal/api"
	"github.com/juliofilizzola/notiflow/internal/broker"
	"github.com/juliofilizzola/notiflow/internal/broker/kafkabroker"
	"github.com/juliofilizzola/notiflow/internal/config"
	"github.com/juliofilizzola/notiflow/internal/contract"
	"github.com/juliofilizzola/notiflow/internal/event"
	"github.com/juliofilizzola/notiflow/internal/idempotency"
	"github.com/juliofilizzola/notiflow/internal/idempotency/redisstore"
	"github.com/juliofilizzola/notiflow/internal/metrics"
	"github.com/juliofilizzola/notiflow/internal/ratelimit"
	"github.com/juliofilizzola/notiflow/internal/sender"
	"github.com/juliofilizzola/notiflow/internal/worker"
)

type App struct {
	cfg    config.Config
	log    *slog.Logger
	broker broker.Broker
	store  contract.IdempotencyStore
	pool   *worker.Pool
	server *http.Server
}

// New wires the application. It fails when a configured dependency is unknown or unreachable.
func New(cfg config.Config, log *slog.Logger) (*App, error) {
	reg := metrics.NewRegistry()
	b, err := newBroker(cfg, log)
	if err != nil {
		return nil, err
	}
	store, err := newStore(cfg)
	if err != nil {
		b.Close()
		return nil, err
	}

	pool := worker.NewPool(cfg.Worker, worker.Deps{
		Consumer: b,
		DLQ:      b,
		Store:    store,
		Limiter:  ratelimit.NewLimiter(cfg.ChannelLimits),
		Sender:   newSenders(log),
		Metrics:  reg,
		Log:      log,
	})

	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           api.NewRouter(b, reg, reg, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	return &App{cfg: cfg, log: log, broker: b, store: store, pool: pool, server: server}, nil
}

func newStore(cfg config.Config) (contract.IdempotencyStore, error) {
	switch cfg.Idempotency.Kind {
	case "redis":
		s, err := redisstore.New(cfg.Idempotency.RedisAddr, cfg.Idempotency.RedisPassword)
		if err != nil {
			return nil, fmt.Errorf("redis idempotency store: %w", err)
		}
		return s, nil
	case "memory":
		return idempotency.NewMemory(), nil
	default:
		return nil, fmt.Errorf("unknown NOTIFLOW_IDEMPOTENCY %q: want redis or memory", cfg.Idempotency.Kind)
	}
}

func newBroker(cfg config.Config, log *slog.Logger) (broker.Broker, error) {
	switch cfg.Broker.Kind {
	case "kafka":
		b, err := kafkabroker.New(kafkabroker.Config{
			Brokers:  cfg.Broker.KafkaBrokers,
			Topic:    cfg.Broker.Topic,
			DLQTopic: cfg.Broker.DLQTopic,
			Group:    cfg.Broker.ConsumerGroup,
		}, log)
		if err != nil {
			return nil, fmt.Errorf("kafka broker: %w", err)
		}
		return b, nil
	case "memory":
		return broker.NewMemory(cfg.QueueSize, cfg.DLQSize), nil
	default:
		return nil, fmt.Errorf("unknown NOTIFLOW_BROKER %q: want kafka or memory", cfg.Broker.Kind)
	}
}

func newSenders(log *slog.Logger) sender.Router {
	return sender.Router{
		event.ChannelEmail: sender.Simulated{Name: "email-provider", Latency: 40 * time.Millisecond, TransientFailureRate: 0.10, PermanentFailureRate: 0.01, Log: log},
		event.ChannelSMS:   sender.Simulated{Name: "sms-provider", Latency: 80 * time.Millisecond, TransientFailureRate: 0.15, PermanentFailureRate: 0.02, Log: log},
		event.ChannelPush:  sender.Simulated{Name: "push-provider", Latency: 15 * time.Millisecond, TransientFailureRate: 0.05, PermanentFailureRate: 0.01, Log: log},
	}
}
