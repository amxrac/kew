package db

import (
	"context"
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

func (db *DB) FetchRunnableJobs(ctx context.Context) ([]job.Job, error) {
	var jobs []job.Job
	err := db.conn.WithContext(ctx).
		Where("status IN (?) AND scheduled_at <= ?", []string{"scheduled", "failed"}, time.Now()).
		Find(&jobs).Error
	return jobs, err
}

func (db *DB) InsertJob(ctx context.Context, jobType, payload string, opts config.EnqueueOptions) (string, error) {
	j := job.Job{
		ID:          uuid.New().String(),
		Status:      job.StatusPending,
		JobType:     jobType,
		Payload:     payload,
		Priority:    opts.Priority,
		MaxRetries:  opts.MaxRetries,
		ScheduledAt: opts.ScheduledAt,
	}

	if j.ScheduledAt != nil {
		j.Status = job.StatusScheduled
	}

	err := db.conn.WithContext(ctx).Create(&j).Error
	if err != nil {
		return "", fmt.Errorf("queng: insert job error: %w", err)
	}
	return j.ID, nil
}
