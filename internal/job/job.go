package job

import (
	"time"

	"gorm.io/gorm"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusScheduled  Status = "scheduled"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusCancelled  Status = "cancelled"
	StatusDead       Status = "dead"
)

type Job struct {
	ID string `json:"id"           gorm:"primaryKey"`
	// QueueName    string         `json:"queue_name" gorm:"index;default:qeng:default"`
	Status       Status         `json:"status"       gorm:"index:idx_status_scheduled;default:pending"`
	JobType      string         `json:"job_type"     gorm:"index"`
	Priority     int            `json:"priority"     gorm:"index;default:0"`
	Payload      string         `json:"payload"`
	CallbackURL  string         `json:"callback_url"`
	Timeout      *time.Duration `json:"timeout"`
	RetryCount   int            `json:"retry_count"`
	MaxRetries   int            `json:"max_retries"`
	ErrorMessage *string        `json:"error_message"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
	DeletedAt    gorm.DeletedAt `json:"deleted_at"   gorm:"index"`
	CompletedAt  *time.Time     `json:"completed_at"`
	ScheduledAt  *time.Time     `json:"scheduled_at" gorm:"index:idx_status_scheduled"`
	LockedAt     *time.Time     `json:"locked_at"    gorm:"index"`
	LockedBy     string         `json:"locked_by"`
}
