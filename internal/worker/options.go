package worker

import (
	"time"
)

// workerConfig holds internal tuning knobs for Processor.
// Keeping this struct unexported forces callers to configure the worker through validated Option functions rather than passing ambiguous zero-value structs.
type workerConfig struct {
	workerCount     int
	queueSize       int
	pollInterval    time.Duration
	cleanupInterval time.Duration
}

// Option mutates a workerConfig during Processor initialization.
type Option func(*workerConfig)

// WithWorkerCount overrides the number of concurrent worker goroutines.
// Furthermore, non-positive values are ignored so an unset environment variable never overwrites a valid default.
func WithWorkerCount(n int) Option {
	return func(wc *workerConfig) {
		if n > 0 {
			wc.workerCount = n
		}
	}
}

// WithQueueSize overrides the capacity of the bounded ingress signal buffer.
func WithQueueSize(n int) Option {
	return func(wc *workerConfig) {
		if n > 0 {
			wc.queueSize = n
		}
	}
}

// WithPollInterval overrides how often idle workers poll PostgreSQL for pending tasks.
func WithPollInterval(d time.Duration) Option {
	return func(wc *workerConfig) {
		if d > 0 {
			wc.pollInterval = d
		}
	}
}

// WithCleanupInterval overrides how often the distributed cleanup sweep checks for stale processing tasks.
func WithCleanupInterval(d time.Duration) Option {
	return func(wc *workerConfig) {
		if d > 0 {
			wc.cleanupInterval = d
		}
	}
}

// newConfig builds a workerConfig with safe defaults and applies each non-nil Option in order.
// That's why callers can construct a ready-to-run Processor with zero arguments while still overriding individual knobs in tests or production.
func newConfig(opts ...Option) workerConfig {
	cfg := workerConfig{
		workerCount:     4,
		queueSize:       100,
		pollInterval:    500 * time.Millisecond,
		cleanupInterval: 30 * time.Second,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return cfg
}
