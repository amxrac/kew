package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/job"
	"gorm.io/gorm"
)

type DB struct {
	conn *gorm.DB
}

var ErrJobNotFound = errors.New("job not found")

func NewDB(conn *gorm.DB) *DB {
	return &DB{conn: conn}
}

func (d *DB) Migrate(models ...interface{}) error {
	if err := d.conn.AutoMigrate(models...); err != nil {
		return fmt.Errorf("db migration error: %w", err)
	}
	return nil
}

func (db *DB) CloseDB() error {
	sqlDB, err := db.conn.DB()
	if err != nil {
		return fmt.Errorf("db close error: %w", err)
	}
	return sqlDB.Close()
}

func (db *DB) GetRunnableJobs(ctx context.Context) ([]job.Job, error) {
	jobs := make([]job.Job, 0)
	err := db.conn.WithContext(ctx).
		Where("status IN (?) AND (scheduled_at IS NULL OR scheduled_at <= ?)", []string{"scheduled", "failed", "pending"}, time.Now()).
		Limit(100).
		Find(&jobs).Error
	return jobs, err
}

func (db *DB) InsertJob(ctx context.Context, jobType, payload string, opts config.EnqueueOptions) (string, error) {
	j := job.Job{
		ID:          uuid.New().String(),
		Status:      job.StatusPending,
		JobType:     jobType,
		Payload:     payload,
		CallbackURL: opts.CallbackURL,
		Priority:    opts.Priority,
		MaxRetries:  opts.MaxRetries,
		ScheduledAt: opts.ScheduledAt,
		Timeout:     opts.Timeout,
		CreatedAt:   time.Now(),
	}

	if j.ScheduledAt != nil {
		j.Status = job.StatusScheduled
	}

	if j.Timeout == nil {
		defaultTimeout := 30 * time.Second
		j.Timeout = &defaultTimeout
	}

	err := db.conn.WithContext(ctx).Create(&j).Error
	if err != nil {
		return "", fmt.Errorf("queng: insert job error: %w", err)
	}
	return j.ID, nil
}

func (db *DB) UpdateJobPriority(ctx context.Context, jobID string, priority int) (*job.Job, error) {
	j, err := db.GetJobByID(ctx, jobID)
	if err != nil {
		return nil, err
	}
	err = db.conn.WithContext(ctx).Model(j).Update("priority", priority).Error
	return j, nil
}

func (db *DB) GetJobByID(ctx context.Context, jobID string) (*job.Job, error) {
	var j job.Job

	err := db.conn.WithContext(ctx).First(&j, "id = ?", jobID).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrJobNotFound
		}
		return nil, err
	}
	return &j, nil
}

func (db *DB) ClaimJob(ctx context.Context, jobID string, workerID int) (bool, error) {
	now := time.Now()

	tx := db.conn.WithContext(ctx).Model(&job.Job{}).Where("id = ? AND status IN ?", jobID, []string{
		string(job.StatusScheduled),
		string(job.StatusFailed),
		string(job.StatusPending),
	}).Updates(map[string]any{
		"status":    job.StatusProcessing,
		"locked_at": now,
		"locked_by": fmt.Sprintf("worker-%d", workerID),
	})
	if tx.Error != nil {
		return false, tx.Error
	}
	if tx.RowsAffected == 0 {
		return false, nil
	}
	return true, nil
}

func (db *DB) MarkJobFailed(ctx context.Context, jobID string, workerID int, nextRetryAt time.Time) (bool, error) {
	res := db.conn.WithContext(ctx).Where("id = ? AND locked_by = ?", jobID, fmt.Sprintf("worker-%d", workerID)).Model(&job.Job{}).Updates(map[string]any{
		"status":       job.StatusFailed,
		"retry_count":  gorm.Expr("retry_count + 1"),
		"scheduled_at": nextRetryAt,
		"locked_at":    nil,
		"locked_by":    nil,
	})
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected > 0, nil
}

func (db *DB) MarkJobDead(ctx context.Context, jobID string, workerID int) (bool, error) {
	res := db.conn.WithContext(ctx).Where("id = ? AND locked_by = ?", jobID, fmt.Sprintf("worker-%d", workerID)).Model(&job.Job{}).Updates(map[string]any{
		"status":    job.StatusDead,
		"locked_at": nil,
		"locked_by": nil,
	})
	if res.Error != nil {
		return false, res.Error
	}

	return res.RowsAffected > 0, nil
}

func (db *DB) MarkJobCancelled(ctx context.Context, jobID string) (bool, error) {
	res := db.conn.WithContext(ctx).Where("id = ? AND status IN ?", jobID, []string{
		string(job.StatusPending),
		string(job.StatusScheduled),
		string(job.StatusFailed),
	}).Model(&job.Job{}).Updates(map[string]any{
		"status":    job.StatusCancelled,
		"locked_at": nil,
		"locked_by": nil,
	})
	if res.Error != nil {
		return false, res.Error
	}

	return res.RowsAffected > 0, nil
}

func (db *DB) MarkJobCompleted(ctx context.Context, jobID string, workerID int, timeCompleted time.Time) (bool, error) {
	res := db.conn.WithContext(ctx).Where("id = ? AND locked_by = ?", jobID, fmt.Sprintf("worker-%d", workerID)).Model(&job.Job{}).Updates(map[string]any{
		"status":       job.StatusCompleted,
		"completed_at": timeCompleted,
		"locked_at":    nil,
		"locked_by":    nil,
	})
	if res.Error != nil {
		return false, res.Error
	}

	return res.RowsAffected > 0, nil
}

func (db *DB) GetStaleJobs(ctx context.Context, cutoffTime time.Time) ([]job.Job, error) {
	var jobs []job.Job

	res := db.conn.WithContext(ctx).Where("status = ? AND locked_at <= ?", job.StatusProcessing, cutoffTime).Find(&jobs)
	if res.Error != nil {
		return nil, res.Error
	}
	return jobs, nil
}

func (db *DB) ResetStaleJobs(ctx context.Context, jobID string) error {
	return db.conn.WithContext(ctx).Model(&job.Job{}).
		Where("id = ?", jobID).
		Updates(map[string]any{
			"status":    job.StatusFailed,
			"locked_at": nil,
			"locked_by": nil,
		}).Error
}

func (db *DB) GetDeadJobs(ctx context.Context) ([]job.Job, error) {
	jobs := make([]job.Job, 0)
	err := db.conn.WithContext(ctx).
		Where("status = ?", job.StatusDead).
		Limit(100).
		Find(&jobs).Error
	return jobs, err
}
