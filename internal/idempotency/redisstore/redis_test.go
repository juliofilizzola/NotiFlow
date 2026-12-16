package redisstore

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// Runs only when NOTIFLOW_TEST_REDIS_ADDR is set, e.g. localhost:6379 after `docker compose up -d redis`.
func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	addr := os.Getenv("NOTIFLOW_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set NOTIFLOW_TEST_REDIS_ADDR to run the Redis integration tests")
	}
	s, err := New(addr, os.Getenv("NOTIFLOW_TEST_REDIS_PASSWORD"))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, fmt.Sprintf("test-%d", time.Now().UnixNano())
}

func TestAcquireBlocksWhileProcessing(t *testing.T) {
	s, id := testStore(t)
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, id, time.Minute); err != nil || !ok {
		t.Fatalf("first acquire = %v, %v; want true", ok, err)
	}
	if ok, _ := s.Acquire(ctx, id, time.Minute); ok {
		t.Fatal("second acquire while processing must fail")
	}
}

func TestCompletedBlocksRedelivery(t *testing.T) {
	s, id := testStore(t)
	ctx := context.Background()

	_, _ = s.Acquire(ctx, id, time.Minute)
	if err := s.Complete(ctx, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.Acquire(ctx, id, time.Minute); ok {
		t.Fatal("completed event must stay blocked within its TTL")
	}
}

func TestReleaseOnlyClearsProcessing(t *testing.T) {
	s, id := testStore(t)
	ctx := context.Background()

	_, _ = s.Acquire(ctx, id, time.Minute)
	if err := s.Release(ctx, id); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.Acquire(ctx, id, time.Minute); !ok {
		t.Fatal("release should free a processing key")
	}

	done := id + "-done"
	_ = s.Complete(ctx, done, time.Minute)
	_ = s.Release(ctx, done)
	if ok, _ := s.Acquire(ctx, done, time.Minute); ok {
		t.Fatal("release must not clear a completed key")
	}
}

func TestKeysExpire(t *testing.T) {
	s, id := testStore(t)
	ctx := context.Background()

	if ok, _ := s.Acquire(ctx, id, 200*time.Millisecond); !ok {
		t.Fatal("acquire failed")
	}
	time.Sleep(400 * time.Millisecond)
	if ok, _ := s.Acquire(ctx, id, time.Minute); !ok {
		t.Fatal("processing key should expire so a redelivery can proceed")
	}
}

func TestNewFailsWhenUnreachable(t *testing.T) {
	if _, err := New("127.0.0.1:1", ""); err == nil {
		t.Fatal("expected a ping error for an unreachable address")
	}
}
