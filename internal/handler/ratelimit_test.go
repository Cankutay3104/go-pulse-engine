package handler_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pulse-engine/internal/handler"

	redis "github.com/redis/go-redis/v9"
)

// fakeLimiter satisfies handler.RateLimiter implicitly; therefore, we can test every middleware branch from outside package handler without Docker.
type fakeLimiter struct {
	allowed    bool
	retryAfter time.Duration
	err        error
	lastKey    string
}

// We use a pointer receiver so Allow can record lastKey; that's why each subtest can verify SplitHostPort port stripping and bare-IP fallback.
func (f *fakeLimiter) Allow(_ context.Context, key string) (bool, time.Duration, error) {
	f.lastKey = key
	return f.allowed, f.retryAfter, f.err
}

func TestRateLimitMiddleware(t *testing.T) {
	t.Run("allowed", func(t *testing.T) {
		nextCalled := false
		dummy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nextCalled = true
			w.WriteHeader(http.StatusOK)
		})

		fake := &fakeLimiter{allowed: true}
		h := handler.Chain(dummy, handler.RequestID, handler.RateLimit(fake))

		req := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		req.RemoteAddr = "203.0.113.10:12345"
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
		}
		if !nextCalled {
			t.Fatal("expected next handler to run when request is allowed")
		}
		if fake.lastKey != "203.0.113.10" {
			t.Fatalf("expected stripped IP key %q, got %q", "203.0.113.10", fake.lastKey)
		}
	})

	t.Run("rejected", func(t *testing.T) {
		nextCalled := false
		dummy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nextCalled = true
			w.WriteHeader(http.StatusOK)
		})

		// We pass 250ms so we can verify Retry-After rounds sub-second waits up to 1 second instead of returning 0.
		fake := &fakeLimiter{
			allowed:    false,
			retryAfter: 250 * time.Millisecond,
		}
		h := handler.Chain(dummy, handler.RequestID, handler.RateLimit(fake))

		req := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		req.RemoteAddr = "203.0.113.10:54321"
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("expected status %d, got %d", http.StatusTooManyRequests, rec.Code)
		}
		if nextCalled {
			t.Fatal("expected next handler not to run when rate limit is exceeded")
		}
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Fatalf("expected Retry-After header %q, got %q", "1", got)
		}

		// We decode into a local wire-contract struct instead of sharing production types; therefore, any accidental JSON tag change in response.go fails this test.
		var body struct {
			RequestID string `json:"request_id"`
			Error     *struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
			t.Fatalf("failed to decode 429 response body: %v", err)
		}
		if body.Error == nil || body.Error.Code != "RATE_LIMIT_EXCEEDED" {
			t.Fatalf("expected error code RATE_LIMIT_EXCEEDED, got %+v", body.Error)
		}
		if body.Error.Message == "" {
			t.Fatal("expected non-empty error message in 429 envelope")
		}
		if body.RequestID == "" {
			t.Fatal("expected non-empty request_id in 429 envelope")
		}
	})

	t.Run("fail_open_on_error", func(t *testing.T) {
		nextCalled := false
		dummy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nextCalled = true
			w.WriteHeader(http.StatusOK)
		})

		fake := &fakeLimiter{err: errors.New("redis connection refused")}
		h := handler.Chain(dummy, handler.RequestID, handler.RateLimit(fake))

		req := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		// Furthermore, omitting the port verifies our SplitHostPort fallback path inside the same subtest.
		req.RemoteAddr = "203.0.113.10"
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected fail-open status %d, got %d", http.StatusOK, rec.Code)
		}
		if !nextCalled {
			t.Fatal("expected next handler to run when limiter returns an error")
		}
		if fake.lastKey != "203.0.113.10" {
			t.Fatalf("expected bare IP fallback key %q, got %q", "203.0.113.10", fake.lastKey)
		}
	})
}

func TestRedisTokenBucket_ConcurrentRace(t *testing.T) {
	const (
		testIP   = "203.0.113.10"
		redisKey = "ratelimit:" + testIP
		workers  = 50
	)

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})

	setupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := rdb.Ping(setupCtx).Err(); err != nil {
		_ = rdb.Close()
		t.Fatalf("ping redis: expected nil, got %v", err)
	}

	// We register key deletion and client closure inside t.Cleanup with a fresh context; therefore, Redis stays clean even if an assertion fails mid-test.
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cleanCancel()
		_ = rdb.Del(cleanCtx, redisKey).Err()
		_ = rdb.Close()
	})

	if err := rdb.Del(setupCtx, redisKey).Err(); err != nil {
		t.Fatalf("delete leftover redis key: %v", err)
	}

	limiter, err := handler.NewRedisTokenBucket(rdb, 5, 2)
	if err != nil {
		t.Fatalf("create redis token bucket: %v", err)
	}

	dummy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := handler.Chain(dummy, handler.RequestID, handler.RateLimit(limiter))

	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)

	start := make(chan struct{})
	var allowedCount, rejectedCount atomic.Int64
	// The reason why errCh is buffered to workers is so that the worker goroutines never block while the main goroutine is parked on done.Wait().
	errCh := make(chan error, workers)

	for i := range workers {
		go func(id int) {
			defer done.Done()
			ready.Done()
			// Every worker blocks on <-start until main closes the channel; that's why all 50 requests collide on Redis at the same instant.
			<-start

			req := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
			// Moreover, assigning a distinct ephemeral port per worker proves SplitHostPort collapses all connections from testIP into one bucket.
			req.RemoteAddr = fmt.Sprintf("%s:%d", testIP, 5000+id)
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, req)

			switch rec.Code {
			case http.StatusOK:
				allowedCount.Add(1)
			case http.StatusTooManyRequests:
				if rec.Header().Get("Retry-After") == "" {
					errCh <- fmt.Errorf("worker %d: expected non-empty Retry-After header on 429", id)
					return
				}
				rejectedCount.Add(1)
			default:
				errCh <- fmt.Errorf("worker %d: unexpected status %d", id, rec.Code)
			}
		}(i)
	}

	ready.Wait()
	close(start)
	done.Wait()

	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if t.Failed() {
		return
	}

	if got := allowedCount.Load(); got != 5 {
		t.Fatalf("expected strictly 5 allowed requests, got %d", got)
	}
	if got := rejectedCount.Load(); got != 45 {
		t.Fatalf("expected strictly 45 rejected requests, got %d", got)
	}

	// At 2 tokens/sec, 500ms refills 1 full token; therefore, sleeping 600ms gives a 100ms cushion against OS timer jitter.
	time.Sleep(600 * time.Millisecond)

	req := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
	req.RemoteAddr = testIP + ":6000"
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d after token refill, got %d", http.StatusOK, rec.Code)
	}
}
