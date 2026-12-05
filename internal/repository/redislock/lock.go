package redislock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	// ErrLockNotAcquired indicates another replica currently holds the distributed lock key.
	ErrLockNotAcquired = errors.New("distributed lock not acquired")
	// ErrLockNotHeld indicates the lease already expired or was replaced by another owner before Release ran.
	ErrLockNotHeld = errors.New("distributed lock not held by caller")
)

// releaseScript verifies the owner token and deletes the lock key inside a single atomic Redis Lua execution.
// The reason why we use Lua instead of GET followed by DEL in Go is to eliminate the check-then-act race window where a lock could expire and be acquired by another node between those two commands.
var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
else
	return 0
end
`)

// Locker coordinates atomic distributed mutex leases backed by Redis.
type Locker struct {
	rdb *redis.Client
}

// NewLocker initializes a Redis-backed distributed Locker.
func NewLocker(rdb *redis.Client) *Locker {
	return &Locker{
		rdb: rdb,
	}
}

// Lease represents an acquired distributed lock bound to a unique random owner token.
// Returning a Lease handle prevents callers from accidentally passing the wrong key or token when releasing the lock.
type Lease struct {
	key   string
	token string
	rdb   *redis.Client
}

// Acquire attempts to claim key atomically with a bounded expiration window using SET ... NX PX.
// Furthermore, generating a 128-bit cryptographically random token ensures each caller has a globally unique fencing identity.
func (l *Locker) Acquire(ctx context.Context, key string, ttl time.Duration) (*Lease, error) {
	if key == "" || ttl <= 0 {
		return nil, fmt.Errorf("invalid lock input: key=%q, ttl=%s", key, ttl)
	}

	// Allocate a 16-byte array on the stack and encode it as lowercase hex; that's why the stored Redis value is UTF-8 safe and readable in logs.
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	token := hex.EncodeToString(buf[:])

	acquired, err := l.rdb.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return nil, fmt.Errorf("acquire lock %q: %w", key, err)
	}

	if !acquired {
		return nil, ErrLockNotAcquired
	}

	return &Lease{
		key:   key,
		token: token,
		rdb:   l.rdb,
	}, nil
}

// Release frees the lock only if Redis still stores this Lease's exact owner token.
// Moreover, redis.NewScript executes via EVALSHA with automatic EVAL fallback; therefore, returning 0 proves our lease expired before we finished our critical section.
func (lease *Lease) Release(ctx context.Context) error {
	deleted, err := releaseScript.Run(ctx, lease.rdb, []string{lease.key}, lease.token).Int64()
	if err != nil {
		return fmt.Errorf("release lock %q: %w", lease.key, err)
	}

	if deleted == 0 {
		return ErrLockNotHeld
	}

	if deleted == 1 {
		return nil
	}

	return fmt.Errorf("unexpected deleted value: %d", deleted)
}

// Token returns the unique owner token stored in Redis for this lease.
func (lease *Lease) Token() string {
	return lease.token
}
