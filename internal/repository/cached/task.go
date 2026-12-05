package cached

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	domain "pulse-engine/internal/domain"

	redis "github.com/redis/go-redis/v9"
	singleflight "golang.org/x/sync/singleflight"
)

// TaskStore defines the consumer-side storage contract that the caching decorator wraps.
// Therefore, any underlying persistence engine (PostgreSQL, Redis, or memory) must satisfy these method signatures without leaking its driver implementation.
type TaskStore interface {
	Create(ctx context.Context, task *domain.Task) error
	GetByID(ctx context.Context, id string) (*domain.Task, error)
	ClaimPendingTask(ctx context.Context) (*domain.Task, error)
	List(ctx context.Context, limit, offset int) ([]*domain.Task, error)
	UpdateStatus(ctx context.Context, task *domain.Task) error
}

// TaskRepository decorates a TaskStore with a Redis Cache-Aside layer and singleflight coalescing.
// That's why callers can swap the raw database repository for this cached decorator without changing any call sites.
type TaskRepository struct {
	underlying TaskStore
	rdb        *redis.Client
	ttl        time.Duration
	group      singleflight.Group
}

// NewTaskRepository initializes the caching decorator with a configurable TTL.
func NewTaskRepository(underlying TaskStore, rdb *redis.Client, ttl time.Duration) *TaskRepository {
	return &TaskRepository{
		underlying: underlying,
		rdb:        rdb,
		ttl:        ttl,
	}
}

// Create inserts the task into the primary database first.
// Furthermore, if the database write succeeds, we proactively write the record to Redis.
func (r *TaskRepository) Create(ctx context.Context, task *domain.Task) error {
	err := r.underlying.Create(ctx, task)
	if err != nil {
		return err
	}

	key := fmt.Sprintf("task:%s", task.ID)

	data, err := json.Marshal(task)
	if err != nil {
		// The reason why we do not return an error here is that PostgreSQL has already committed the transaction; therefore, a caching failure should only trigger a warning ratherthan aborting the creation flow.
		slog.Warn("serialization fail for caching", "key", key, "error", err)
		return nil
	}

	if setErr := r.rdb.Set(ctx, key, data, r.ttl).Err(); setErr != nil {
		slog.Warn("failed to warm redis cache after create", "key", key, "error", setErr)
	}

	return nil
}

// getFromCache performs a single Redis lookup and JSON decode.
// Extracting this helper prevents duplicating error handling across the lock-free fast path and the singleflight re-check.
func (r *TaskRepository) getFromCache(ctx context.Context, key string) (*domain.Task, bool) {
	val, err := r.rdb.Get(ctx, key).Result()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			// The reason why we ignore redis.Nil is that a cache miss is normal; therefore, we only log when Redis suffers an unexpected network or socket error.
			slog.Warn("failed to read from cache", "key", key, "error", err)
		}
		return nil, false
	}

	var task domain.Task
	if unmarshalErr := json.Unmarshal([]byte(val), &task); unmarshalErr != nil {
		// If unmarshaling fails, the cached data is corrupted; therefore, we log a warning and fall through to PostgreSQL on disk.
		slog.Warn("failed to unmarshal cached task", "key", key, "error", unmarshalErr)
		return nil, false
	}

	return &task, true
}

// GetByID implements Cache-Aside pattern with singleflight stampede protection.
// It checks Redis RAM first; moreover, if the key is missing or degraded, it transparently falls back to PostgreSQL on disk.
func (r *TaskRepository) GetByID(ctx context.Context, id string) (*domain.Task, error) {
	key := fmt.Sprintf("task:%s", id)

	// Step 1: Lock-free fast path in Redis RAM; that's why normal cache hits never contend on singleflight's internal mutex.
	if task, ok := r.getFromCache(ctx, key); ok {
		return task, nil
	}

	// Step 2: Coalesce concurrent cache misses for the same key into a single database lookup.
	result, err, _ := r.group.Do(key, func() (any, error) {
		// Furthermore, we detach cancellation from the caller's context so one client disconnecting does not abort the shared database query for other waiting goroutines.
		groupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()

		// Re-check Redis inside the singleflight leader; that's why a late goroutine entering Do right after an earlier leader populated Redis still hits RAM instead of PostgreSQL.
		if task, ok := r.getFromCache(groupCtx, key); ok {
			return task, nil
		}

		task, err := r.underlying.GetByID(groupCtx, id)
		if err != nil {
			return nil, fmt.Errorf("task does not exist or database failed: %w", err)
		}

		data, err := json.Marshal(task)
		if err != nil || data == nil {
			slog.Warn("failed to serialize task after databse fetch", "key", key, "error", err)
			return task, nil
		}

		if setErr := r.rdb.Set(groupCtx, key, data, r.ttl).Err(); setErr != nil {
			slog.Warn("failed to write task to redis cache", "key", key, "error", setErr)
		}

		return task, nil
	})
	if err != nil {
		return nil, err
	}

	task, ok := result.(*domain.Task)
	if !ok {
		return nil, fmt.Errorf("unexpected type for task: %T", result)
	}

	// Return a shallow copy so coalesced callers never share a mutable pointer across goroutines.
	copied := *task
	return &copied, nil
}

// ClaimPendingTask claims a task through pessimistic locking on disk.
// Because the task state transitions from PENDING to PROCESSING, we must invalidate the cache entry to prevent stale reads.
func (r *TaskRepository) ClaimPendingTask(ctx context.Context) (*domain.Task, error) {
	task, err := r.underlying.ClaimPendingTask(ctx)
	if err != nil || task == nil {
		return task, err
	}

	// Invalidate stale cache record
	key := fmt.Sprintf("task:%s", task.ID)
	if delErr := r.rdb.Del(ctx, key).Err(); delErr != nil {
		slog.Warn("failed to invalidate cached task after claim", "key", key, "error", delErr)
	}

	return task, nil
}

// List delegates paginated queries directly to the underlying store.
// The reason why we bypass Redis here is that paginated list caches suffer from high invalidation churn on every task creation.
func (r *TaskRepository) List(ctx context.Context, limit, offset int) ([]*domain.Task, error) {
	return r.underlying.List(ctx, limit, offset)
}

func (r *TaskRepository) UpdateStatus(ctx context.Context, task *domain.Task) error {
	if err := r.underlying.UpdateStatus(ctx, task); err != nil {
		return err
	}

	key := fmt.Sprintf("task:%s", task.ID)

	if delErr := r.rdb.Del(ctx, key).Err(); delErr != nil {
		slog.WarnContext(ctx, "failed to invalidate cached task after status update", "key", key, "error", delErr)
	}
	return nil
}
