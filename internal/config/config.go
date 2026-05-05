package config

import (
	"log"
	"time"
)

type Config struct {
	// postgresql connection string
	DSN string

	// default: "localhost:6379"
	RedisAddr string

	// default: ""
	RedisPassword string

	// default: 5
	Workers int

	Logger *log.Logger

	// duration after which a job is considered stale and can be retried
	// default: 5 minutes
	JobTimeout time.Duration

	// redis key for the job queue
	// default: qeng:default
	QueueName string

	// max number of open db connections
	// default: 25
	MaxOpenConns int

	// max number of idle db connections
	// default: 25
	MaxIdleConns int

	// max lifetime of a db connection
	// default: 5 minutes
	ConnMaxLifetime time.Duration
}

type EnqueueOptions struct {
	// higher values indicate higher job priority
	Priority int

	// max number of retries for a failed job
	MaxRetries int

	// time at which the job should be executed
	// the job is enqueued immediately if the time is in the past or nil
	ScheduledAt *time.Time

	// max time the job handler can run before being cancelled *
	// default: no timeout
	Timeout *time.Duration

	// url to notify after the job completes
	// job result will be POSTed to this endpoint
	CallbackURL string
}

func (c Config) WithDefaults() Config {
	out := c
	if out.DSN == "" {
		out.DSN = "postgres://localhost:5432/queng?sslmode=disable"
	}
	if out.RedisAddr == "" {
		out.RedisAddr = "localhost:6379"
	}
	if out.Workers <= 0 {
		out.Workers = 5
	}
	if out.Logger == nil {
		out.Logger = log.Default()
	}
	if out.JobTimeout <= 0 {
		out.JobTimeout = 5 * time.Minute
	}
	if out.QueueName == "" {
		out.QueueName = "qeng:default"
	}
	if out.MaxOpenConns <= 0 {
		out.MaxOpenConns = 25
	}
	if out.MaxIdleConns <= 0 {
		out.MaxIdleConns = 25
	}
	if out.ConnMaxLifetime <= 0 {
		out.ConnMaxLifetime = 5 * time.Minute
	}
	return out
}
