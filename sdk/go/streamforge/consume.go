package streamforge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Handler processes one message. Returning nil acknowledges it; returning an
// error retries it with the queue's backoff (or dead-letters it on its last
// attempt). A panic counts as an error.
type Handler func(ctx context.Context, m *Message) error

// ConsumeOptions controls Consume.
type ConsumeOptions struct {
	// Concurrency is how many messages are processed at once. Default 1.
	Concurrency int
	// DisableAutoExtend stops Consume from extending the visibility timeout
	// of messages whose handler is still running.
	DisableAutoExtend bool
	// Logger receives errors talking to StreamForge. Default slog.Default().
	Logger *slog.Logger
}

// Consume receives messages and passes them to handler until ctx is
// cancelled, then waits for running handlers to finish and returns nil.
// While a handler runs, Consume keeps its message hidden from other
// consumers by extending its visibility timeout, so long jobs are not
// delivered twice.
func (q *Queue) Consume(ctx context.Context, handler Handler, opts ConsumeOptions) error {
	if opts.Concurrency <= 0 {
		opts.Concurrency = 1
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	log := opts.Logger.With("queue", q.name)
	var wg sync.WaitGroup
	var fatal error
	var fatalOnce sync.Once
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := 0; i < opts.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			backoff := time.Second
			for ctx.Err() == nil {
				msgs, err := q.Receive(ctx, ReceiveOptions{MaxMessages: 1, Wait: 20 * time.Second})
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					var apiErr *APIError
					if errors.As(err, &apiErr) && (apiErr.Status == 401 || apiErr.Status == 403 || apiErr.Status == 404) {
						fatalOnce.Do(func() { fatal = err; cancel() })
						return
					}
					log.Warn("streamforge: receive failed; retrying", "err", err, "in", backoff)
					select {
					case <-time.After(backoff):
					case <-ctx.Done():
					}
					backoff = min(backoff*2, 30*time.Second)
					continue
				}
				backoff = time.Second
				for _, m := range msgs {
					q.process(ctx, m, handler, opts, log)
				}
			}
		}()
	}
	wg.Wait()
	return fatal
}

func (q *Queue) process(ctx context.Context, m *Message, handler Handler, opts ConsumeOptions, log *slog.Logger) {
	// Handlers and the final ack/nack use a context that survives Consume's
	// cancellation, so a shutdown lets in-progress work finish cleanly.
	workCtx := context.WithoutCancel(ctx)
	stop := make(chan struct{})
	var extender sync.WaitGroup
	if !opts.DisableAutoExtend {
		lease := m.VisibleUntil.Sub(m.receivedAt)
		if lease > 2*time.Second {
			extender.Add(1)
			go func() {
				defer extender.Done()
				t := time.NewTicker(lease / 2)
				defer t.Stop()
				for {
					select {
					case <-stop:
						return
					case <-t.C:
						if err := m.Extend(workCtx, lease); err != nil {
							log.Warn("streamforge: could not extend message lease", "message", m.ID, "err", err)
						}
					}
				}
			}()
		}
	}
	err := safeCall(workCtx, handler, m)
	close(stop)
	extender.Wait()
	if err == nil {
		if err := m.Ack(workCtx); err != nil {
			log.Error("streamforge: ack failed; the message will be delivered again", "message", m.ID, "err", err)
		}
		return
	}
	if _, nerr := m.Nack(workCtx, err); nerr != nil {
		log.Error("streamforge: nack failed; the message will be retried after its visibility timeout", "message", m.ID, "err", nerr)
	}
}

func safeCall(ctx context.Context, h Handler, m *Message) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return h(ctx, m)
}
