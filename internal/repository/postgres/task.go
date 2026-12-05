package postgres

import (
	"context"
	"errors"
	"fmt"
	domain "pulse-engine/internal/domain"

	pgx "github.com/jackc/pgx/v5"
	pgxpool "github.com/jackc/pgx/v5/pgxpool"
)

// TaskRepository persists and queries tasks in PostgreSQL.
// It manages interactions through a bounded connection pool; that's why multiple concurrent workers can execute queries without exhausting OS file descriptors.
type TaskRepository struct {
	pool *pgxpool.Pool
}

// NewTaskRepository initializes a PostgreSQL task repository backed by the given pool.
func NewTaskRepository(pool *pgxpool.Pool) *TaskRepository {
	return &TaskRepository{
		pool: pool,
	}
}

// Create inserts a new task tuple into the database heap.
// The reason why we use parameterized bind variables ($1 through $5) is to leverage PostgreSQL's Extended Query Protocol so that the values are transmitted separately from the query tree, preventing SQL injection vulnerabilities.
func (r *TaskRepository) Create(ctx context.Context, task *domain.Task) error {
	query := `
	INSERT INTO tasks (id, payload, status, created_at, updated_at) VALUES ($1, $2, $3, $4, $5);`

	_, err := r.pool.Exec(ctx, query, task.ID, task.Payload, task.Status, task.CreatedAt, task.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert task: %w", err)
	}
	return nil
}

// GetByID fetches a specific task by its primary key.
// Moreover, if the record does not exist on disk, we translate pgx.ErrNoRows into domain.ErrTaskNotFound so that upper layers never have to depend on the PostgreSQL driver.
func (r *TaskRepository) GetByID(ctx context.Context, id string) (*domain.Task, error) {
	query := `SELECT id, payload, status, created_at, updated_at FROM tasks WHERE id = $1;`

	row := r.pool.QueryRow(ctx, query, id)

	var task domain.Task

	err := row.Scan(&task.ID, &task.Payload, &task.Status, &task.CreatedAt, &task.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrTaskNotFound
		}
		return nil, fmt.Errorf("get task by id: %w", err)
	}
	return &task, nil
}

// ClaimPendingTask locks and transitions a pending task using pessimistic concurrency control.
// The reason why we execute this within an explicit transaction is to ensure that row locking and status mutation occur atomically; furthermore, FOR UPDATE writes an exclusive lock in PostgreSQL shared memory, while SKIP LOCKED instructs the engine to bypass rows currently held by concurrent workers. Therefore, multiple workers polling simultaneously will never process the same task twice.
func (r *TaskRepository) ClaimPendingTask(ctx context.Context) (*domain.Task, error) {
	var claimed *domain.Task

	err := WithTx(ctx, r.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(ctx context.Context, tx pgx.Tx) error {
		query := `
		SELECT id, payload, status, created_at, updated_at
		FROM tasks
		WHERE status = 'PENDING'
		ORDER BY created_at ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED;`

		row := tx.QueryRow(ctx, query)

		var task domain.Task

		err := row.Scan(&task.ID, &task.Payload, &task.Status, &task.CreatedAt, &task.UpdatedAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				// Queue is empty or all pending tasks are locked, returning nil cleanly.
				return nil
			}
			return fmt.Errorf("claim pending task: %w", err)
		}

		// We run the domain state transition before writing to PostgreSQL; that's why illegal transitions fail before hitting disk, and both RAM and disk receive the exact same UpdatedAt timestamp.
		if err = task.TransitionTo(domain.StatusProcessing); err != nil {
			return err
		}

		updateQuery := `UPDATE tasks SET status = $1, updated_at = $2 WHERE id = $3;`

		_, err = tx.Exec(ctx, updateQuery, task.Status, task.UpdatedAt, task.ID)
		if err != nil {
			return fmt.Errorf("update task status: %w", err)
		}

		claimed = &task
		return nil
	})

	if err != nil {
		// Moreover, checking err after WithTx returns ensures an uncommitted task pointer never leaks to the caller if tx.Commit fails.
		return nil, err
	}

	return claimed, nil
}

// List returns a paginated slice of tasks ordered from newest to oldest.
// Furthermore, we defer rows.Close immediately and check rows.Err after iteration so a dropped connection never leaves a pool slot pinned or returns silently truncated data.
func (r *TaskRepository) List(ctx context.Context, limit, offset int) ([]*domain.Task, error) {
	query := `
	SELECT id, payload, status, created_at, updated_at 
	FROM tasks 
	ORDER BY created_at
	DESC LIMIT $1 OFFSET $2;`

	rows, err := r.pool.Query(ctx, query, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	// Pre-allocate up to limit while guarding against negative values that would panic in make.
	tasks := make([]*domain.Task, 0, max(limit, 0))

	for rows.Next() {
		var task domain.Task

		err := rows.Scan(&task.ID, &task.Payload, &task.Status, &task.CreatedAt, &task.UpdatedAt)
		if err != nil {
			return nil, fmt.Errorf("scan task row: %w", err)
		}

		tasks = append(tasks, &task)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task rows: %w", err)
	}
	return tasks, nil
}

func (r *TaskRepository) UpdateStatus(ctx context.Context, task *domain.Task) error {
	query := `
	UPDATE tasks SET status = $1, updated_at = $2 WHERE id = $3;`

	tag, err := r.pool.Exec(ctx, query, task.Status, task.UpdatedAt, task.ID)
	if err != nil {
		return fmt.Errorf("update task status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrTaskNotFound
	}
	return nil
}
