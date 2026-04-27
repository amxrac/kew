package cache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisClient struct {
	client *redis.Client
}

func NewRedisClient(ctx context.Context, addr string, password string) (*RedisClient, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
	})

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := client.Ping(pingCtx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &RedisClient{client: client}, nil
}

func (r *RedisClient) CloseRedis() error {
	return r.client.Close()
}

func (r *RedisClient) EnqueueJob(ctx context.Context, queueName string, priority int, jobID string) error {
	return r.client.ZAdd(
		ctx, queueName, redis.Z{
			Score:  float64(priority),
			Member: jobID,
		}).Err()
}

func (r *RedisClient) DequeueJob(ctx context.Context, timeout time.Duration, queueName string) (string, error) {
	result, err := r.client.BZPopMax(ctx, timeout, queueName).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", fmt.Errorf("no jobs available")
		}
		return "", err
	}
	jobID, ok := result.Member.(string)
	if !ok {
		return "", fmt.Errorf("invalid job type in queue")
	}
	return jobID, nil
}
