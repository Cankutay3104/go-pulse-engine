package handler

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"time"

	redis "github.com/redis/go-redis/v9"
)

// We declare the Lua script at package level; therefore, go-redis computes its SHA-1 hash once at startup and uses EVALSHA on every request instead of re-sending the script text.
var tokenBucketScript = redis.NewScript(`
local capacity    = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local cost        = tonumber(ARGV[3])

-- We read Redis's own server clock rather than Go's time.Now(); that's why clock skew across multiple API replicas cannot corrupt elapsed time math.
local now    = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'last_refill')

-- Declare both variables outside the if/else block; otherwise, Lua block scoping would destroy them before the allow/reject check.
local tokens
local last_refill

if not bucket[1] or not bucket[2] then
	-- Missing Redis hash fields arrive as false in Lua; therefore, a first-time client starts with a full bucket.
	tokens = capacity
	last_refill = now_ms
else
	tokens = tonumber(bucket[1])
	last_refill = tonumber(bucket[2])

	local elapsed_sec = math.max(0, (now_ms - last_refill) / 1000)
	tokens = math.min(capacity, tokens + elapsed_sec * refill_rate)
	-- Furthermore, we must advance last_refill to now_ms so the next request does not double-count the same elapsed window.
	last_refill = now_ms
end

-- PEXPIRE requires an integer; moreover, setting TTL to 2x full-refill time ensures idle client keys expire automatically without exhausting Redis RAM.
local ttl_ms = math.max(1000, math.ceil((capacity / refill_rate) * 2000))

if tokens >= cost then
	tokens = tokens - cost
	redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'last_refill', last_refill)
	redis.call('PEXPIRE', KEYS[1], ttl_ms)
	return {1, 0}
else
	-- The reason why we skip HSET on rejection is to avoid turning a 429 flood into unnecessary Redis write I/O; the stored timestamp still yields the exact same refill math later.
	local retry_after_ms = math.ceil(((cost - tokens) / refill_rate) * 1000)
	return {0, retry_after_ms}
end
`)

type RateLimiter interface {
	Allow(ctx context.Context, key string) (allowed bool, retryAfter time.Duration, err error)
}

type RedisTokenBucket struct {
	rdb        *redis.Client
	capacity   float64
	refillRate float64
}

func NewRedisTokenBucket(rdb *redis.Client, capacity float64, refillRate float64) (*RedisTokenBucket, error) {
	if rdb == nil {
		return nil, fmt.Errorf("redis client cannot be nil")
	}
	if capacity <= 0 || refillRate <= 0 {
		return nil, fmt.Errorf("capacity and refillRate must be positive: capacity=%f, refillRate=%f", capacity, refillRate)
	}

	return &RedisTokenBucket{
		rdb:        rdb,
		capacity:   capacity,
		refillRate: refillRate,
	}, nil
}

func (tb *RedisTokenBucket) Allow(ctx context.Context, key string) (allowed bool, retryAfter time.Duration, err error) {
	redisKey := "ratelimit:" + key

	res, err := tokenBucketScript.Run(ctx, tb.rdb, []string{redisKey}, tb.capacity, tb.refillRate, 1).Int64Slice()
	if err != nil {
		return false, 0, fmt.Errorf("cannot run token bucket script: %w", err)
	}

	if len(res) != 2 {
		return false, 0, fmt.Errorf("unexpected token bucket script result length %d: %v", len(res), res)
	}

	return res[0] == 1, time.Duration(res[1]) * time.Millisecond, nil
}

// RateLimit is a standalone package-level function rather than a method on RedisTokenBucket; therefore, tests can inject any fake implementing RateLimiter without needing Docker.
func RateLimit(limiter RateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// We strip the ephemeral TCP source port with SplitHostPort; that's why a client opening multiple connections still shares one bucket per IP.
			ip, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				// Unit tests often set a bare IP without a port; therefore, we fall back to RemoteAddr instead of keying on an empty string.
				ip = r.RemoteAddr
			}

			allowed, retryAfter, err := limiter.Allow(r.Context(), ip)
			if err != nil {
				// We fail open when Redis is unreachable; that's why a temporary cache outage degrades rate limiting instead of taking down the entire API.
				slog.WarnContext(r.Context(), "rate limiter failed; failing open",
					"request_id", RequestIDFromContext(r.Context()),
					"ip", ip,
					"error", err,
				)
				next.ServeHTTP(w, r)
				return
			}

			if !allowed {
				// Retry-After expects whole seconds; moreover, clamping to at least 1 prevents sending "Retry-After: 0" for sub-second waits.
				retrySec := max(1, int(math.Ceil(retryAfter.Seconds())))
				w.Header().Set("Retry-After", strconv.Itoa(retrySec))
				writeEnvelope(w, http.StatusTooManyRequests, apiResponse{
					RequestID: RequestIDFromContext(r.Context()),
					Error: &errorDetail{
						Code:    "RATE_LIMIT_EXCEEDED",
						Message: "rate limit exceeded; retry later",
					},
				})
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
