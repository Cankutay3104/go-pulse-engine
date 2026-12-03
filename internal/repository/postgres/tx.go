package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	pgx "github.com/jackc/pgx/v5"
	pgxpool "github.com/jackc/pgx/v5/pgxpool"
)

const rollbackTimeout = 5 * time.Second

// WithTx executes fn inside a PostgreSQL transaction using the supplied isolation options.
// Therefore, any returned error, canceled context, or runtime panic triggers a safe rollback before the connection returns to pgxpool.
func WithTx(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, fn func(ctx context.Context, tx pgx.Tx) error) (err error) {
	tx, err := pool.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	// We track commit completion with an explicit flag rather than checking err == nil; that's why even an abnormal exit like runtime.Goexit still triggers a rollback.
	committed := false

	defer func() {
		p := recover()

		// If tx.Commit already succeeded, no rollback is needed; therefore, we return early without allocating a timeout context.
		if committed {
			return
		}

		// We detach cancellation from ctx so a disconnected HTTP client cannot abort the ROLLBACK packet; furthermore, the 5-second timeout prevents this goroutine from hanging if PostgreSQL becomes unreachable.
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()

		rbErr := tx.Rollback(rbCtx)
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			if p != nil {
				slog.ErrorContext(ctx, "failed to rollback transaction after panic", "panic", p, "error", rbErr)
			} else {
				// Moreover, errors.Join attaches the rollback failure without overwriting the root cause from fn or Commit, so upstream errors.Is and errors.As checks keep working.
				err = errors.Join(err, fmt.Errorf("rollback tx: %w", rbErr))
			}
		}

		if p != nil {
			// The reason why we re-panic instead of converting p into an error is so the outer HTTP Recover middleware captures the stack trace and returns 500.
			panic(p)
		}
	}()

	if err = fn(ctx, tx); err != nil {
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}

	committed = true
	return nil
}
