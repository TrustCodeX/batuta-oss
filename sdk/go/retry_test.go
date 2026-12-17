package batuta

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReconnectDelay(t *testing.T) {
	for attempt, limit := range map[int]time.Duration{-1: 500, 0: 500, 1: 500, 2: 1000, 3: 2000, 4: 4000, 5: 5000, 1 << 30: 5000} {
		seen := map[time.Duration]bool{}
		for range 128 {
			d := ReconnectDelay(attempt)
			if d < limit*time.Millisecond/2 || d >= limit*time.Millisecond {
				t.Fatalf("attempt %d: %s", attempt, d)
			}
			seen[d] = true
		}
		if len(seen) < 2 {
			t.Fatal("synchronized retries")
		}
	}
}

func TestCancelDuringReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	failed := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		cfg := WorkerConfig{
			Queue: "stock", WorkerID: "test",
			WaitForWork: func(context.Context) (func(bool) error, error) { return nil, errors.New("offline") },
			OnError:     func(error) { failed <- struct{}{} },
		}
		done <- (&Client{}).RunWorker(ctx, cfg, func(context.Context, Claim) (Object, error) {
			panic("unexpected claim")
		})
	}()
	select {
	case <-failed:
		cancel()
	case <-time.After(time.Second):
		t.Fatal("missing failure")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("backoff ignored cancellation")
	}
}

func TestReconnectStopsOnRejectedCredentials(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	attempts := 0
	cfg := WorkerConfig{
		Queue: "stock", WorkerID: "rejected",
		WaitForWork: func(context.Context) (func(bool) error, error) {
			attempts++
			return nil, &APIError{Status: 403, Message: "revoked"}
		},
	}
	err := (&Client{}).RunWorker(ctx, cfg, func(context.Context, Claim) (Object, error) {
		panic("unexpected claim")
	})
	var denied *APIError
	if !errors.As(err, &denied) || denied.Status != 403 || attempts != 1 {
		t.Fatalf("expected immediate denial, got %v after %d attempts", err, attempts)
	}
}
