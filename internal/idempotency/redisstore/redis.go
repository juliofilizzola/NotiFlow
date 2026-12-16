// Package redisstore implements contract.IdempotencyStore on Redis, so every
// replica shares the same idempotency keys.
package redisstore

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix       = "notiflow:idem:"
	stateProcessing = "processing"
	stateCompleted  = "completed"
	pingTimeout     = 5 * time.Second
)

// releaseScript deletes the key only while it is still "processing", so a late
// Release cannot erase a completion marker written by another worker.
var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == "processing" then
  return redis.call("DEL", KEYS[1])
end
return 0`)

type Store struct {
	client *redis.Client
}

// New connects and pings Redis, so a wrong address fails at startup.
func New(addr, password string) (*Store, error) {
	c := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("ping %s: %w", addr, err)
	}
	return &Store{client: c}, nil
}

// Acquire claims the key with SET NX PX. It returns false when the key is already held.
func (s *Store) Acquire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.client.SetNX(ctx, keyPrefix+key, stateProcessing, ttl).Result()
}

// Complete marks the key as done for CompletedTTL, so redeliveries are skipped.
func (s *Store) Complete(ctx context.Context, key string, ttl time.Duration) error {
	return s.client.Set(ctx, keyPrefix+key, stateCompleted, ttl).Err()
}

// Release frees a key that is still processing, so a failed event can be retried.
func (s *Store) Release(ctx context.Context, key string) error {
	return releaseScript.Run(ctx, s.client, []string{keyPrefix + key}).Err()
}

func (s *Store) Close() error {
	return s.client.Close()
}
