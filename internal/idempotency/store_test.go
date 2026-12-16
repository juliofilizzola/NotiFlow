package idempotency

import (
	"context"
	"testing"
	"time"
)

func newTestStore(now *time.Time) *Memory {
	m := NewMemory()
	m.now = func() time.Time { return *now }
	return m
}

func TestAcquireBlocksWhileProcessing(t *testing.T) {
	now := time.Unix(0, 0)
	m := newTestStore(&now)
	ctx := context.Background()

	if ok, _ := m.Acquire(ctx, "e1", time.Minute); !ok {
		t.Fatal("first acquire should succeed")
	}
	if ok, _ := m.Acquire(ctx, "e1", time.Minute); ok {
		t.Fatal("second acquire while processing should fail")
	}
}

func TestProcessingKeyExpiresForRedelivery(t *testing.T) {
	now := time.Unix(0, 0)
	m := newTestStore(&now)
	ctx := context.Background()

	_, _ = m.Acquire(ctx, "e1", time.Minute)
	now = now.Add(time.Minute)
	if ok, _ := m.Acquire(ctx, "e1", time.Minute); !ok {
		t.Fatal("processing key should expire so a redelivery can proceed")
	}
}

func TestCompletedBlocksUntilTTL(t *testing.T) {
	now := time.Unix(0, 0)
	m := newTestStore(&now)
	ctx := context.Background()

	_, _ = m.Acquire(ctx, "e1", time.Minute)
	if err := m.Complete(ctx, "e1", time.Hour); err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Minute)
	if ok, _ := m.Acquire(ctx, "e1", time.Minute); ok {
		t.Fatal("completed event must stay blocked within its TTL")
	}
	now = now.Add(31 * time.Minute)
	if ok, _ := m.Acquire(ctx, "e1", time.Minute); !ok {
		t.Fatal("completed event should be acquirable after its TTL")
	}
}

func TestReleaseOnlyClearsProcessing(t *testing.T) {
	now := time.Unix(0, 0)
	m := newTestStore(&now)
	ctx := context.Background()

	_, _ = m.Acquire(ctx, "e1", time.Minute)
	_ = m.Release(ctx, "e1")
	if ok, _ := m.Acquire(ctx, "e1", time.Minute); !ok {
		t.Fatal("release should free a processing key")
	}

	_ = m.Complete(ctx, "e2", time.Hour)
	_ = m.Release(ctx, "e2")
	if ok, _ := m.Acquire(ctx, "e2", time.Minute); ok {
		t.Fatal("release must not clear a completed key")
	}
}
