package queue

import (
	"context"
	"fmt"
	"sync"
	"time"

	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/qatalystlimited/queue-engine/internal/cache"
	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/db"
	"github.com/qatalystlimited/queue-engine/internal/job"
)

type Queue struct {
	cfg         config.Config
	registry    map[string]func(context.Context, string) error
	mu          sync.RWMutex // for safe concurrent access of registry
	db          *db.DB
	redisClient *cache.RedisClient
}

// opens a GORM/Postgres connection for the queue using the provided DSN via the config
func (q *Queue) ConnectDB(dsn string) (*db.DB, error) {
	conn, err := gorm.Open(gormpostgres.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("open DB: %w", err)
	}
	sqlDB, err := conn.DB()
	if err != nil {
		return nil, fmt.Errorf("get *sql.DB: %w", err)
	}
	if q.cfg.MaxOpenConns > 0 {
		sqlDB.SetMaxOpenConns(q.cfg.MaxOpenConns)
	}
	if q.cfg.MaxIdleConns > 0 {
		sqlDB.SetMaxIdleConns(q.cfg.MaxIdleConns)
	}
	if q.cfg.ConnMaxLifetime > 0 {
		sqlDB.SetConnMaxLifetime(q.cfg.ConnMaxLifetime)
	}
	return db.NewDB(conn), nil
}

// creates a new queue with defaults
func New(cfg config.Config) *Queue {
	return &Queue{
		cfg:      cfg.WithDefaults(),
		registry: make(map[string]func(context.Context, string) error),
	}
}

// safely associates a handler function with a named job type
func (q *Queue) Register(jobType string, handler func(ctx context.Context, payload string) error) {
	q.mu.Lock()
	q.registry[jobType] = handler
	q.mu.Unlock()
}

// connects to pgsql db & redis
func (q *Queue) Connect(ctx context.Context) error {
	pgDB, err := q.ConnectDB(q.cfg.DSN)
	if err != nil {
		return fmt.Errorf("queng: postgres connection error: %w", err)
	}
	q.db = pgDB
	if err := q.db.Migrate(&job.Job{}); err != nil {
		return fmt.Errorf("queng: migration error: %w", err)
	}

	redisClient, err := cache.NewRedisClient(ctx, q.cfg.RedisAddr, q.cfg.RedisPassword)
	if err != nil {
		return fmt.Errorf("queng: redis connection error: %w", err)
	}
	q.redisClient = redisClient
	return nil
}

// disconnects from pgsql db & redis
func (q *Queue) Close() error {
	if q.db != nil {
		if err := q.db.CloseDB(); err != nil {
			return fmt.Errorf("queng: close db error: %w", err)

		}
	}
	if q.redisClient != nil {
		if err := q.redisClient.CloseRedis(); err != nil {
			return fmt.Errorf("queng: close redis error: %w", err)

		}
	}
	return nil
}

// blocks until the provided context is cancelled, then performs graceful shutdown returning any accumulated errors. if there are multiple failures, only the first is returned
func (q *Queue) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 3)

	wg.Add(1)
	go func() {
		defer wg.Done()
		q.runWorkerPool(ctx, q.cfg.Workers)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		q.runScheduler(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		//
	}()

	<-ctx.Done()
	wg.Done()

	// return the first error, if any exists
	close(errCh)
	for e := range errCh {
		return e
	}

	return nil
}

func (q *Queue) Enqueue(ctx context.Context, jobType, payload string, opts config.EnqueueOptions) (string, error) {
	jobID, err := q.db.InsertJob(ctx, jobType, payload, opts)
	if err != nil {
		return "", fmt.Errorf("queng: db insert error: %w", err)
	}

	// pushes immediate jobs into the redis queue
	if opts.ScheduledAt == nil || opts.ScheduledAt.Before(time.Now()) {
		err := q.redisClient.EnqueueJob(ctx, q.cfg.QueueName, opts.Priority, jobID)
		if err != nil {
			return "", fmt.Errorf("queng: enqueue redis error: %w", err)
		}
	}

	return jobID, nil
}
