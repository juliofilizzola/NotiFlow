package config

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/juliofilizzola/notiflow/internal/event"
	"github.com/juliofilizzola/notiflow/internal/ratelimit"
	"github.com/juliofilizzola/notiflow/internal/retry"
	"github.com/juliofilizzola/notiflow/internal/worker"
)

type Config struct {
	Addr            string
	QueueSize       int
	DLQSize         int
	ShutdownTimeout time.Duration
	Broker          BrokerConfig
	Idempotency     IdempotencyConfig
	Worker          worker.Config
	ChannelLimits   map[event.Channel]ratelimit.Limit
}

// IdempotencyConfig selects the duplicate-detection store. Kind is "redis" (default) or "memory".
type IdempotencyConfig struct {
	Kind          string
	RedisAddr     string
	RedisPassword string
}

// BrokerConfig selects the transport. Kind is "kafka" (default) or "memory" (dev and tests only).
type BrokerConfig struct {
	Kind          string
	KafkaBrokers  []string
	Topic         string
	DLQTopic      string
	ConsumerGroup string
}

func Load() Config {
	return Config{
		Addr:            envString("NOTIFLOW_ADDR", ":8080"),
		QueueSize:       10_000,
		DLQSize:         1_000,
		ShutdownTimeout: 30 * time.Second,
		Broker: BrokerConfig{
			Kind:          envString("NOTIFLOW_BROKER", "kafka"),
			KafkaBrokers:  envList("NOTIFLOW_KAFKA_BROKERS", "localhost:9092"),
			Topic:         envString("NOTIFLOW_KAFKA_TOPIC", "notifications"),
			DLQTopic:      envString("NOTIFLOW_KAFKA_DLQ_TOPIC", "notifications.dlq"),
			ConsumerGroup: envString("NOTIFLOW_KAFKA_GROUP", "notiflow"),
		},
		Idempotency: IdempotencyConfig{
			Kind:          envString("NOTIFLOW_IDEMPOTENCY", "redis"),
			RedisAddr:     envString("NOTIFLOW_REDIS_ADDR", "localhost:6379"),
			RedisPassword: os.Getenv("NOTIFLOW_REDIS_PASSWORD"),
		},
		Worker: worker.Config{
			Workers:        envInt("NOTIFLOW_WORKERS", 32),
			Retry:          retry.Policy{MaxAttempts: 3, BaseDelay: 200 * time.Millisecond, MaxDelay: 5 * time.Second},
			AttemptTimeout: 10 * time.Second,
			ProcessingTTL:  2 * time.Minute,
			CompletedTTL:   24 * time.Hour,
		},
		ChannelLimits: map[event.Channel]ratelimit.Limit{
			event.ChannelEmail: {PerSecond: 100, Burst: 100},
			event.ChannelSMS:   {PerSecond: 20, Burst: 10},
			event.ChannelPush:  {PerSecond: 500, Burst: 500},
		},
	}
}

func envString(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// envList splits a comma-separated variable, trimming blanks.
func envList(key, fallback string) []string {
	var out []string
	for _, v := range strings.Split(envString(key, fallback), ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func envInt(key string, fallback int) int {
	n, err := strconv.Atoi(os.Getenv(key))
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
