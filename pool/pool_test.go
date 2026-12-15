package pool_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/murkh/go-worker-pool/pool"
)

func TestRunPool_BoundsConcurrency(t *testing.T) {
	const totalJobs = 100
	const maxConcurrent = 5

	var active atomic.Int32
	var peak atomic.Int32

	jobs := make([]pool.Job, totalJobs)
	for i := range jobs {
		jobs[i] = func(ctx context.Context) error {
			curr := active.Add(1)
			for {
				prev := peak.Load()
				if curr <= prev || peak.CompareAndSwap(prev, curr) {
					break
				}
			}

			time.Sleep(10 * time.Millisecond)
			active.Add(-1)
			return nil
		}
	}

	if err := pool.RunPool(context.Background(), jobs, maxConcurrent); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if peak.Load() > maxConcurrent {
		t.Fatalf("exceeded concurrency limit: got %d, want <= %d", peak.Load(), maxConcurrent)
	}

	if peak.Load() < maxConcurrent {
		t.Logf("warning: peak concurrency was %d (expected close to %d)", peak.Load(), maxConcurrent)
	}
}

func TestRunPool_PropogatesErrorAndCancelsSiblings(t *testing.T) {
	sentinelErr := errors.New("boom at time 3")
	var cancelledCount atomic.Int32

	jobs := make([]pool.Job, 20)
	for i := range jobs {
		idx := i
		jobs[i] = func(ctx context.Context) error {
			if idx == 3 {
				time.Sleep(15 * time.Millisecond)
				return sentinelErr
			}
			<-ctx.Done()
			cancelledCount.Add(1)
			return ctx.Err()
		}
	}

	err := pool.RunPool(context.Background(), jobs, 5)
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("expected error wrapping %v, got %v", sentinelErr, err)
	}
	if cancelledCount.Load() == 0 {
		t.Fatal("expected sibling workers to observe context cancellation")
	}
}

func TestRunWithDrain_CompletesInFlightOnShutdown(t *testing.T) {
	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancelDrain()

	var completed atomic.Int32
	started := make(chan struct{})

	jobs := make([]pool.Job, 10)
	for i := range jobs {
		idx := i
		jobs[i] = func(ctx context.Context) error {
			if idx == 0 {
				close(started)
			}
			// Simulate work that takes 80ms—must finish during drain window
			select {
			case <-time.After(80 * time.Millisecond):
				completed.Add(1)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- pool.RunWithDrain(shutdownCtx, drainCtx, jobs, 2)
	}()

	// Wait until first batch of 2 jobs is in-flight, then trigger SIGTERM
	<-started
	time.Sleep(10 * time.Millisecond)
	cancelShutdown()

	if err := <-errCh; err != nil {
		t.Fatalf("expected clean drain, got error: %v", err)
	}

	// Only the 2 in-flight jobs should have run; the remaining 8 were not scheduled
	if got := completed.Load(); got != 2 {
		t.Fatalf("expected 2 in-flight jobs to drain cleanly, got %d", got)
	}
}

func TestRunWithDrain_TimesOutIfJobHangs(t *testing.T) {
	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelDrain()

	started := make(chan struct{})
	jobs := []pool.Job{
		func(ctx context.Context) error {
			close(started)
			<-ctx.Done() // Hangs until drainCtx expires
			return ctx.Err()
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- pool.RunWithDrain(shutdownCtx, drainCtx, jobs, 1)
	}()

	<-started
	cancelShutdown()

	err := <-errCh
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on hung drain, got %v", err)
	}
}
