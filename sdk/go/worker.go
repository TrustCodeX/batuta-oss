package batuta

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
)

type Handler func(context.Context, Claim) (Object, error)

// WaitForWork blocks until a queue hint arrives. The returned callback
// acknowledges the hint if claimed or stale, and retries on poll failure.
// Both functions must support concurrent workers and cancellation.
type WaitForWork func(context.Context) (settle func(ack bool) error, err error)

type WorkerConfig struct {
	WaitForWork       WaitForWork
	Queue             string
	Domain            string
	WorkerID          string
	Concurrency       int
	HeartbeatInterval time.Duration
	PollWait          time.Duration
	// OnError may be called concurrently by the polling goroutines.
	OnError func(error)
}

// RunWorker polls and processes tasks until ctx is canceled or the server
// rejects the worker credentials. Handlers should honor their context and
// tolerate duplicate effects after a lease expires.
func (c *Client) RunWorker(ctx context.Context, config WorkerConfig, handler Handler) error {
	if handler == nil || config.Queue == "" || config.WorkerID == "" {
		return errors.New("worker precisa de fila, ID e handler")
	}
	if config.Concurrency == 0 {
		config.Concurrency = 1
	}
	if config.Concurrency < 1 || config.Concurrency > 100 {
		return errors.New("concorrência precisa estar entre 1 e 100")
	}
	if config.PollWait == 0 {
		config.PollWait = 3 * time.Second
	}
	if config.PollWait < 0 || config.PollWait > 10*time.Second {
		return errors.New("espera de polling precisa estar entre 0 e 10 segundos")
	}
	if config.HeartbeatInterval <= 0 {
		config.HeartbeatInterval = 15 * time.Second
	}
	groupContext, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	denied := make(chan error, 1)
	for i := 0; i < config.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			delay := 250 * time.Millisecond
			for groupContext.Err() == nil {
				claim, err := c.nextClaim(groupContext, config)
				if err != nil {
					var remote *APIError
					if errors.As(err, &remote) && (remote.Status == http.StatusUnauthorized || remote.Status == http.StatusForbidden || remote.Status == http.StatusBadRequest) {
						select {
						case denied <- err:
						default:
						}
						cancel()
						return
					}
					if groupContext.Err() != nil {
						return
					}
					config.report(err)
					if !sleep(groupContext, delay) {
						return
					}
					delay = min(5*time.Second, delay*2)
					continue
				}
				delay = 250 * time.Millisecond
				if claim == nil {
					continue
				}
				config.report(c.perform(groupContext, *claim, config, handler))
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-denied:
		return err
	default:
		return ctx.Err()
	}
}

func (c *Client) perform(ctx context.Context, claim Claim, config WorkerConfig, handler Handler) error {
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	if claim.Task.Deadline != nil {
		deadlineContext, stop := context.WithDeadline(work, *claim.Task.Deadline)
		defer stop()
		work = deadlineContext
	}
	interval := config.HeartbeatInterval
	if claim.Task.ResponseTimeout > 0 {
		interval = min(interval, time.Duration(claim.Task.ResponseTimeout)*time.Second/3)
	}
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	heartbeatContext, stopHeartbeat := context.WithCancel(work)
	heartbeatDone := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatContext.Done():
				heartbeatDone <- nil
				return
			case <-ticker.C:
				if err := c.Heartbeat(heartbeatContext, claim.Task); err != nil {
					if heartbeatContext.Err() != nil {
						heartbeatDone <- nil
						return
					}
					heartbeatDone <- err
					cancel()
					return
				}
			}
		}
	}()
	output, handlerErr := handler(work, claim)
	stopHeartbeat()
	if err := <-heartbeatDone; err != nil {
		return err
	}
	if work.Err() != nil {
		return work.Err()
	}
	// Terminal updates are idempotent by lease and payload. Retry transient
	// failures so the result can settle after a dropped HTTP response.
	for attempt := 0; attempt < 3; attempt++ {
		var err error
		if handlerErr != nil {
			err = c.Fail(work, claim.Task, handlerErr.Error())
		} else {
			err = c.Complete(work, claim.Task, output)
		}
		if err == nil {
			return nil
		}
		var remote *APIError
		if attempt == 2 || (errors.As(err, &remote) && remote.Status < 500) {
			return err
		}
		if !sleep(work, time.Duration(attempt+1)*200*time.Millisecond) {
			return work.Err()
		}
	}
	return nil
}

func (c WorkerConfig) report(err error) {
	if err != nil && c.OnError != nil {
		c.OnError(err)
	}
}

func sleep(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Client) nextClaim(ctx context.Context, cfg WorkerConfig) (*Claim, error) {
	if cfg.WaitForWork == nil {
		return c.Poll(ctx, cfg.Queue, cfg.Domain, cfg.WorkerID, cfg.PollWait)
	}
	settle, err := cfg.WaitForWork(ctx)
	if err != nil {
		return nil, err
	}
	if settle == nil {
		return nil, errors.New("missing notification callback")
	}
	claim, err := c.poll(ctx, cfg.Queue, cfg.Domain, cfg.WorkerID, 0, true)
	// A lost broker ACK must never discard an already acquired lease.
	cfg.report(settle(err == nil))
	return claim, err
}
