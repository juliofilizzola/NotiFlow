package app

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/juliofilizzola/notiflow/internal/config"
)

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestDefaultBrokerIsKafka(t *testing.T) {
	t.Setenv("NOTIFLOW_BROKER", "")
	if kind := config.Load().Broker.Kind; kind != "kafka" {
		t.Fatalf("default broker = %q, want kafka", kind)
	}
}

func TestNewRejectsUnknownBroker(t *testing.T) {
	cfg := config.Load()
	cfg.Broker.Kind = "rabbitmq"
	_, err := New(cfg, testLogger())
	if err == nil || !strings.Contains(err.Error(), `unknown NOTIFLOW_BROKER "rabbitmq"`) {
		t.Fatalf("err = %v, want unknown broker error", err)
	}
}

func TestNewWithMemoryBroker(t *testing.T) {
	cfg := config.Load()
	cfg.Broker.Kind = "memory"
	a, err := New(cfg, testLogger())
	if err != nil {
		t.Fatalf("New with memory broker: %v", err)
	}
	a.broker.Close()
}

func TestNewFailsFastWhenKafkaUnreachable(t *testing.T) {
	cfg := config.Load()
	cfg.Broker.Kind = "kafka"
	cfg.Broker.KafkaBrokers = []string{"127.0.0.1:1"} // nothing listens here
	_, err := New(cfg, testLogger())
	if err == nil || !strings.Contains(err.Error(), "kafka broker") {
		t.Fatalf("err = %v, want a kafka broker startup error", err)
	}
}

func TestDefaultIdempotencyIsRedis(t *testing.T) {
	t.Setenv("NOTIFLOW_IDEMPOTENCY", "")
	if kind := config.Load().Idempotency.Kind; kind != "redis" {
		t.Fatalf("default idempotency store = %q, want redis", kind)
	}
}

func TestNewRejectsUnknownIdempotencyStore(t *testing.T) {
	cfg := config.Load()
	cfg.Broker.Kind = "memory"
	cfg.Idempotency.Kind = "etcd"
	_, err := New(cfg, testLogger())
	if err == nil || !strings.Contains(err.Error(), `unknown NOTIFLOW_IDEMPOTENCY "etcd"`) {
		t.Fatalf("err = %v, want unknown idempotency store error", err)
	}
}

func TestNewWithMemoryStore(t *testing.T) {
	cfg := config.Load()
	cfg.Broker.Kind = "memory"
	cfg.Idempotency.Kind = "memory"
	a, err := New(cfg, testLogger())
	if err != nil {
		t.Fatalf("New with memory store: %v", err)
	}
	a.broker.Close()
}

func TestNewFailsFastWhenRedisUnreachable(t *testing.T) {
	cfg := config.Load()
	cfg.Broker.Kind = "memory"
	cfg.Idempotency.Kind = "redis"
	cfg.Idempotency.RedisAddr = "127.0.0.1:1"
	_, err := New(cfg, testLogger())
	if err == nil || !strings.Contains(err.Error(), "redis idempotency store") {
		t.Fatalf("err = %v, want a redis startup error", err)
	}
}
