package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisClient struct {
	rdb *redis.Client
}

func NewRedisClient(ctx context.Context, addr string, password string) (*RedisClient, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		// DB:           config.DB,
		// PoolSize:     config.PoolSize,
		// MinIdleConns: config.MinIdleConns,
		// DialTimeout:  config.DialTimeout,
		// ReadTimeout:  config.ReadTimeout,
		// WriteTimeout: config.WriteTimeout,
	})

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &RedisClient{rdb: rdb}, nil
}
