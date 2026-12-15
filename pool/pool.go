package pool

import (
	"context"
	"errors"
	"fmt"
	"log"

	"golang.org/x/sync/errgroup"
)

type Job func(ctx context.Context) error

// RunPool executes jobs with a bounded concurrency limit (semaphore)
// and cancels remaining work on the first error (errgroup).
func RunPool(ctx context.Context, jobs []Job, maxConcurrent int) error {
	if maxConcurrent <= 0 {
		return errors.New("maxConcurrent must be greater than 0")
	}

	g, groupCtx := errgroup.WithContext(ctx)
	sem := make(chan struct{}, maxConcurrent)

	for i, job := range jobs {
		select {
		case sem <- struct{}{}:
		case <-groupCtx.Done():
			// Wait for already-scheduled workers to finish before returning
			if err := g.Wait(); err != nil {
				return err
			}
			return fmt.Errorf("pool cancelled before scheduling job %d: %w", i, groupCtx.Err())
		}

		g.Go(func() error {
			defer func() { <-sem }()

			if err := job(groupCtx); err != nil {
				return fmt.Errorf("job %d failed: %w", i, err)
			}
			return nil
		})
	}

	return g.Wait()
}

// RunWithDrain stops scheduling new jobs when shutdownCtx is cancelled (e.g., SIGTERM),
// while giving already-running jobs up to drainCtx to finish cleanly.
func RunWithDrain(shutdownCtx, drainCtx context.Context, jobs []Job, maxConcurrent int) error {

	if maxConcurrent <= 0 {
		return errors.New("maxConcurrent must be greater than 0")
	}

	g, execCtx := errgroup.WithContext(drainCtx)
	sem := make(chan struct{}, maxConcurrent)
	done := make(chan error, 1)

	go func() {
		for i, job := range jobs {
			select {
			case sem <- struct{}{}:
			case <-shutdownCtx.Done():
				log.Printf("shutdown signal received; stopped scheduling at job %d/%d", i, len(jobs))
				done <- g.Wait()
				return
			case <-execCtx.Done():
				done <- g.Wait()
				return
			}

			g.Go(func() error {
				defer func() { <-sem }()
				if err := job(execCtx); err != nil {
					return fmt.Errorf("job %d failed: %w", i, err)
				}
				return nil
			})
		}
		done <- g.Wait()
	}()

	select {
	case err := <-done:
		return err
	case <-shutdownCtx.Done():
		log.Printf("draining in-flight jobs......")
		select {
		case err := <-done:
			log.Println("drain completed within grace period")
			return err
		case <-drainCtx.Done():
			return fmt.Errorf("drain timed out, some jobs may be incomplete: %w", drainCtx.Err())
		}
	}
}
