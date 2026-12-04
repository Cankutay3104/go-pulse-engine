package worker

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	domain "pulse-engine/internal/domain"
)

// TaskStore defines the minimal 2-method persistence contract owned by the worker package.
// Therefore, Processor stays completely decoupled from PostgreSQL or Redis drivers and can be stress-tested with fast in-memory fakes.
type TaskStore interface {
	ClaimPendingTask(ctx context.Context) (*domain.Task, error)
	UpdateStatus(ctx context.Context, task *domain.Task) error
}

// TaskFunc executes the business work for a single claimed task.
type TaskFunc func(ctx context.Context, task *domain.Task) error

// Processor runs a bounded pool of background goroutines that claim and execute pending tasks.
// Moreover, signals uses zero-byte struct{} tokens purely for bounded backpressure and instant wake-ups, while PostgreSQL remains the single source of truth via FOR UPDATE SKIP LOCKED.
type Processor struct {
	store   TaskStore
	exec    TaskFunc
	cfg     workerConfig
	signals chan struct{}
	wg      sync.WaitGroup
}

// NewProcessor allocates a Processor configured with safe defaults and any supplied functional options.
func NewProcessor(store TaskStore, exec TaskFunc, opts ...Option) *Processor {
	cfg := newConfig(opts...)

	return &Processor{
		store:   store,
		exec:    exec,
		cfg:     cfg,
		signals: make(chan struct{}, cfg.queueSize),
	}
}

// Enqueue attempts a non-blocking push onto the bounded wake-up channel.
// The reason why we check ctx.Err() before select is to prevent a canceled caller from sneaking a signal into a non-full channel via select's pseudo-random case choice; furthermore, the default branch sheds load immediately with domain.ErrQueueFull when the queue saturates.
func (p *Processor) Enqueue(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	select {
	case p.signals <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return domain.ErrQueueFull
	}
}

// drain repeatedly claims and executes pending tasks until the queue empties or ctx is canceled.
// That's why a burst of tasks is cleared at full speed on a single wake-up instead of waiting for the next pollInterval tick.
func (p *Processor) drain(ctx context.Context) {
	for ctx.Err() == nil {
		task, err := p.store.ClaimPendingTask(ctx)
		if err != nil {
			// Skip logging expected cancellation errors during clean shutdown; otherwise, exit drain to avoid spinning tightly against a failing database.
			if ctx.Err() != nil {
				return
			}
			slog.ErrorContext(ctx, "processor drain", "error", err)
			return
		}

		if task == nil {
			return
		}

		p.executeTask(ctx, task)
	}
}

// runSafe executes p.exec inside a panic boundary and converts any crash into a returned error.
// The reason why we recover here instead of re-panicking is that background worker goroutines have no HTTP Recover middleware above them; therefore, an unhandled panic would kill the entire server process.
func (p *Processor) runSafe(ctx context.Context, task *domain.Task) (err error) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}

		slog.ErrorContext(ctx, "task execution panicked",
			"task_id", task.ID,
			"panic", r,
			"stack", string(debug.Stack()),
		)

		err = fmt.Errorf("task panicked: %v", r)
	}()

	return p.exec(ctx, task)
}

// executeTask runs the task callback, transitions the domain state machine, and persists the final status.
func (p *Processor) executeTask(ctx context.Context, task *domain.Task) {
	var nextStatus domain.TaskStatus

	execErr := p.runSafe(ctx, task)
	if execErr != nil {
		// Log failed jobs at Warn rather than Error because the worker handled the failure cleanly and marked the task FAILED.
		slog.WarnContext(ctx, "task execution failed", "task_id", task.ID, "error", execErr)
		nextStatus = domain.StatusFailed
	} else {
		nextStatus = domain.StatusCompleted
	}

	err := task.TransitionTo(nextStatus)
	if err != nil {
		slog.ErrorContext(ctx, "transition to next status", "task_id", task.ID, "error", err)
		return
	}

	// We detach cancellation from ctx with a bounded 5-second timeout; that's why a shutdown signal arriving right after execution finishes does not abort persisting the final status to PostgreSQL.
	updateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	err = p.store.UpdateStatus(updateCtx, task)
	if err != nil {
		slog.ErrorContext(updateCtx, "update status", "task_id", task.ID, "error", err)
		return
	}
}

// Start launches the configured pool of worker goroutines and returns immediately.
// We increment p.wg before spawning each goroutine to guarantee a strict happens-before relationship with Wait(); moreover, shutting down via ctx.Done() avoids closing p.signals while concurrent HTTP handlers may still call Enqueue.
func (p *Processor) Start(ctx context.Context) {
	for range p.cfg.workerCount {
		p.wg.Add(1)

		go func() {
			defer p.wg.Done()

			// Always stop the ticker on exit so its timer resources are released cleanly without leaking.
			ticker := time.NewTicker(p.cfg.pollInterval)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-p.signals:
					p.drain(ctx)
				case <-ticker.C:
					p.drain(ctx)
				}
			}
		}()
	}
}

// Wait blocks until every worker goroutine spawned by Start has exited cleanly.
func (p *Processor) Wait() {
	p.wg.Wait()
}
