package app

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/juliofilizzola/notiflow/internal/broker"
)

func (a *App) Run(ctx context.Context) error {
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	poolDone := make(chan struct{})
	go func() {
		a.pool.Run(workCtx)
		close(poolDone)
	}()
	if dl, ok := a.broker.(deadLetterSource); ok {
		go a.drainDLQ(dl.DeadLetters())
	}

	serverErr := make(chan error, 1)
	go func() {
		a.log.Info("listening", "addr", a.server.Addr)
		if err := a.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	var err error
	select {
	case <-ctx.Done():
	case err = <-serverErr:
	}
	a.shutdown(cancelWork, poolDone)
	return err
}

func (a *App) shutdown(cancelWork context.CancelFunc, poolDone <-chan struct{}) {
	a.log.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()

	if err := a.server.Shutdown(ctx); err != nil {
		a.log.Error("http shutdown", "err", err)
	}
	a.broker.Close()

	select {
	case <-poolDone:
	case <-ctx.Done():
		a.log.Warn("drain timeout, cancelling in-flight work")
		cancelWork()
		<-poolDone
	}
	if c, ok := a.store.(io.Closer); ok {
		if err := c.Close(); err != nil {
			a.log.Error("idempotency store close", "err", err)
		}
	}
	a.log.Info("stopped")
}

// deadLetterSource is implemented by brokers that keep dead letters in process (memory).
// Kafka writes them to a topic instead, so nothing needs to drain them here.
type deadLetterSource interface {
	DeadLetters() <-chan broker.DeadLetter
}

func (a *App) drainDLQ(dead <-chan broker.DeadLetter) {
	for dl := range dead {
		a.log.Warn("dlq", "event_id", dl.Event.EventID, "attempts", dl.Attempts, "permanent", dl.Permanent, "reason", dl.Reason)
	}
}
