package redislock_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	redislock "pulse-engine/internal/repository/redislock"

	redis "github.com/redis/go-redis/v9"
)

// newTestRedis connects to Redis, clears any leftover state for key, and registers deterministic cleanup.
// Calling t.Helper() ensures that any failure line reported by go test points to the caller test rather than this setup helper.
func newTestRedis(t *testing.T, key string) *redis.Client {
	t.Helper()

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})

	setupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rdb.Ping(setupCtx).Err(); err != nil {
		_ = rdb.Close()
		t.Fatalf("ping redis at %s: %v", addr, err)
	}

	// Register cleanup with a fresh timeout context; therefore, test keys never linger in Redis even if an assertion fails midway.
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cleanCancel()
		_ = rdb.Del(cleanCtx, key).Err()
		_ = rdb.Close()
	})

	if err := rdb.Del(setupCtx, key).Err(); err != nil {
		t.Fatalf("clear leftover redis key %q: %v", key, err)
	}

	return rdb
}

func TestLocker_ConcurrentAcquire_StrictlyOneWins(t *testing.T) {
	const (
		workers = 10
		testKey = "lock:test:concurrent"
	)

	rdb := newTestRedis(t, testKey)
	locker := redislock.NewLocker(rdb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)

	start := make(chan struct{})
	// We buffer winnerCh and errCh to workers rather than 1; that's why a buggy Acquire letting multiple winners through still exits cleanly and fails the counter assertion instead of deadlocking.
	winnerCh := make(chan *redislock.Lease, workers)
	errCh := make(chan error, workers)

	var acquired, notAcquired atomic.Int64

	for range workers {
		go func() {
			defer done.Done()
			ready.Done()

			// Every goroutine blocks here until main closes start; therefore, all 10 contenders hit Redis SET NX PX at the same instant.
			<-start

			lease, err := locker.Acquire(ctx, testKey, 5*time.Second)
			if err == nil {
				acquired.Add(1)
				winnerCh <- lease
			} else if errors.Is(err, redislock.ErrLockNotAcquired) {
				notAcquired.Add(1)
			} else {
				errCh <- err
			}
		}()
	}

	ready.Wait()
	close(start)
	done.Wait()

	close(errCh)
	for err := range errCh {
		t.Errorf("unexpected acquire error: %v", err)
	}
	if t.Failed() {
		return
	}

	if gotAcq, gotMiss := acquired.Load(), notAcquired.Load(); gotAcq != 1 || gotMiss != int64(workers-1) {
		t.Fatalf("expected strictly 1 acquired and %d not acquired, got acquired=%d notAcquired=%d", workers-1, gotAcq, gotMiss)
	}

	close(winnerCh)
	winner := <-winnerCh

	if err := winner.Release(ctx); err != nil {
		t.Fatalf("release winning lease: expected nil, got %v", err)
	}

	// Re-acquiring immediately proves that the Lua release script actually deleted the key from Redis.
	nextLease, err := locker.Acquire(ctx, testKey, 5*time.Second)
	if err != nil {
		t.Fatalf("re-acquire lock after release: expected nil, got %v", err)
	}

	if err := nextLease.Release(ctx); err != nil {
		t.Fatalf("release re-acquired lease: expected nil, got %v", err)
	}
}

func TestLease_Release_OwnerFencing(t *testing.T) {
	const testKey = "lock:test:fencing"

	rdb := newTestRedis(t, testKey)
	locker := redislock.NewLocker(rdb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Owner A acquires a short-lived lease that will expire while Owner A is stalled.
	leaseA, err := locker.Acquire(ctx, testKey, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("acquire leaseA: expected nil, got %v", err)
	}

	// Wait past leaseA's 150ms TTL so Redis automatically evicts the key before Owner B arrives.
	time.Sleep(220 * time.Millisecond)

	leaseB, err := locker.Acquire(ctx, testKey, 5*time.Second)
	if err != nil {
		t.Fatalf("acquire leaseB after leaseA expiry: expected nil, got %v", err)
	}
	if leaseB.Token() == leaseA.Token() {
		t.Fatalf("expected distinct owner tokens for leaseA and leaseB, both got %q", leaseA.Token())
	}

	// Stale Owner A tries to release its expired lease; the reason why this must return ErrLockNotHeld is that Redis now holds leaseB's token.
	err = leaseA.Release(ctx)
	if !errors.Is(err, redislock.ErrLockNotHeld) {
		t.Fatalf("stale leaseA.Release: expected %v, got %v", redislock.ErrLockNotHeld, err)
	}

	// Furthermore, reading the raw Redis key proves the Lua script left Owner B's active lock completely intact.
	val, err := rdb.Get(ctx, testKey).Result()
	if err != nil {
		t.Fatalf("read active lock key from redis: expected nil, got %v", err)
	}
	if val != leaseB.Token() {
		t.Fatalf("expected redis to retain leaseB token %q, got %q", leaseB.Token(), val)
	}

	if err := leaseB.Release(ctx); err != nil {
		t.Fatalf("release active leaseB: expected nil, got %v", err)
	}
}
