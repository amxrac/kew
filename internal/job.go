package job

import (
	"time"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

type Job struct {
	ID     string
	Status Status
	// QueueName
	// Priority
	Payload    []byte
	RetryCount int
	MaxRetries int
	Error      *string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}
