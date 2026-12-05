package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	domain "pulse-engine/internal/domain"
	handler "pulse-engine/internal/handler"
	cached "pulse-engine/internal/repository/cached"
	postgres "pulse-engine/internal/repository/postgres"
	service "pulse-engine/internal/service"
	worker "pulse-engine/internal/worker"

	pgxpool "github.com/jackc/pgx/v5/pgxpool"
	godotenv "github.com/joho/godotenv"
	redis "github.com/redis/go-redis/v9"
)

func main() {
	// Configure structured JSON logging
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// We parse .env and if the file is absent in production containers, we proceed safely.
	_ = godotenv.Load()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		slog.Error("DATABASE_URL environment variable is not set")
		os.Exit(1)
	}

	config, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		slog.Error("failed to parse database configuration", "error", err)
		os.Exit(1)
	}

	// Connection pool tuning
	config.MaxConns = 15
	config.MaxConnIdleTime = 15 * time.Minute
	config.MaxConnLifetime = 1 * time.Hour
	config.MinConns = 2

	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Initialize connection pool and verify network connectivity immediately
	pool, err := pgxpool.NewWithConfig(pingCtx, config)
	if err != nil {
		slog.Error("failed to allocate connection pool", "error", err)
		os.Exit(1)
	}
	if err = pool.Ping(pingCtx); err != nil {
		slog.Error("failed to ping database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	repo := postgres.NewTaskRepository(pool)

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		slog.Error("REDIS_ADDR environment variable is not set")
		os.Exit(1)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		PoolSize:     10,
		MinIdleConns: 2,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})

	// Derive a dedicated timeout for Redis so previous database startup time does not eat into its deadline.
	redisPingCtx, redisCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer redisCancel()

	if err := rdb.Ping(redisPingCtx).Err(); err != nil {
		slog.Error("cannot ping redis", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()

	// We initialize the rate limiter only after Redis responds to PING; therefore, startup fails cleanly on connectivity before wiring middleware.
	limiter, err := handler.NewRedisTokenBucket(rdb, 10, 2)
	if err != nil {
		slog.Error("failed to instantiate rate limiter", "error", err)
		os.Exit(1)
	}

	// Wrap the PostgreSQL repository with our Redis Cache-Aside decorator.
	cachedRepo := cached.NewTaskRepository(repo, rdb, 5*time.Minute)

	execTask := func(ctx context.Context, task *domain.Task) error {
		slog.InfoContext(ctx, "processing task", "task_id", task.ID)
		return nil
	}

	proc := worker.NewProcessor(cachedRepo, execTask)

	workerCtx, stopWorkers := context.WithCancel(context.Background())
	proc.Start(workerCtx)
	defer func() {
		stopWorkers()
		proc.Wait()
	}()

	taskServ := service.NewTaskService(cachedRepo, cachedRepo, proc, nil)
	taskHandler := handler.NewTaskHandler(taskServ, taskServ)

	mux := http.NewServeMux()
	// Register /healthz directly on the root mux; that's why liveness probes never get blocked by rate limiting during a traffic spike.
	mux.HandleFunc("GET /healthz", handler.HealthHandler)

	// Register all /v1/ endpoints exclusively on taskMux; furthermore, wrapping taskMux inside RateLimit protects every task route automatically without stripping /v1/.
	taskMux := http.NewServeMux()
	taskHandler.RegisterRoutes(taskMux)
	mux.Handle("/v1/", handler.RateLimit(limiter)(taskMux))

	// Keep RequestID, Logger, and Recover on the outermost root mux; therefore, rejected 429 responses still carry X-Request-ID and appear in JSON access logs.
	wrappedMux := handler.Chain(mux, handler.RequestID, handler.Logger, handler.Recover)

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      wrappedMux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	slog.Info("starting pulse-engine api", "addr", srv.Addr)
	if err = srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server fatal crash", "error", err)
		os.Exit(1)
	}
}
