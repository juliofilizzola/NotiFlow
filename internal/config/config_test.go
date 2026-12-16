package config

import (
	"testing"

	"github.com/juliofilizzola/notiflow/internal/event"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("NOTIFLOW_ADDR", "")
	t.Setenv("NOTIFLOW_WORKERS", "")
	cfg := Load()
	if cfg.Addr != ":8080" {
		t.Errorf("Addr = %q, want :8080", cfg.Addr)
	}
	if cfg.Worker.Workers != 32 {
		t.Errorf("Workers = %d, want 32", cfg.Worker.Workers)
	}
	if cfg.Worker.Retry.MaxAttempts != 3 {
		t.Errorf("MaxAttempts = %d, want 3", cfg.Worker.Retry.MaxAttempts)
	}
	for _, ch := range []event.Channel{event.ChannelEmail, event.ChannelSMS, event.ChannelPush} {
		if _, ok := cfg.ChannelLimits[ch]; !ok {
			t.Errorf("no rate limit configured for %q", ch)
		}
	}
}

func TestLoadReadsEnv(t *testing.T) {
	t.Setenv("NOTIFLOW_ADDR", ":9090")
	t.Setenv("NOTIFLOW_WORKERS", "4")
	cfg := Load()
	if cfg.Addr != ":9090" || cfg.Worker.Workers != 4 {
		t.Fatalf("got addr=%q workers=%d, want :9090 and 4", cfg.Addr, cfg.Worker.Workers)
	}
}

func TestEnvIntFallsBackOnInvalidValues(t *testing.T) {
	for _, raw := range []string{"", "abc", "0", "-3"} {
		t.Setenv("NOTIFLOW_TEST_INT", raw)
		if got := envInt("NOTIFLOW_TEST_INT", 7); got != 7 {
			t.Errorf("envInt(%q) = %d, want fallback 7", raw, got)
		}
	}
}
