package worker

import (
	"context"

	domain "pulse-engine/internal/domain"

	"golang.org/x/sync/errgroup"
)

// ProcessBatch runs fn concurrently across a bounded errgroup pipeline of workers and fails fast on the first error.
// Therefore, a single task failure cancels gctx immediately so the producer and sibling workers stop without leaking goroutines.
func ProcessBatch(ctx context.Context, tasks []*domain.Task, workers int, fn TaskFunc) error {
	if len(tasks) == 0 {
		return nil
	}

	if workers <= 0 {
		workers = 1
	}

	g, gctx := errgroup.WithContext(ctx)
	// Sizing the channel buffer to workers keeps memory O(workers) while letting the producer stay one batch ahead of consumers.
	ch := make(chan *domain.Task, workers)

	// Stage 1: Single producer owns closing ch via defer; furthermore, selecting on gctx.Done() prevents the producer from hanging forever if all workers abort early on error.
	g.Go(func() error {
		defer close(ch)

		for _, task := range tasks {
			select {
			case ch <- task:
			case <-gctx.Done():
				return gctx.Err()
			}
		}
		return nil
	})

	// Stage 2: Bounded consumer pool draining ch until EOF (!ok) or fail-fast cancellation.
	for range workers {
		g.Go(func() error {
			for {
				select {
				case <-gctx.Done():
					return gctx.Err()
				case task, ok := <-ch:
					if !ok {
						return nil
					}
					// Re-check gctx.Err() before running fn; that's why a buffered task is not executed if cancellation arrived simultaneously with the channel read.
					if gctx.Err() != nil {
						return gctx.Err()
					}
					if err := fn(gctx, task); err != nil {
						return err
					}
				}
			}
		})
	}

	return g.Wait()
}
