package queue

import (
	"context"
	"fmt"
	"sync"

	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/qatalystlimited/queue-engine/internal/cache"
	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/db"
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
