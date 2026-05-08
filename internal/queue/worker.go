package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/cache"
	"github.com/qatalystlimited/queue-engine/internal/db"
	"github.com/qatalystlimited/queue-engine/internal/job"
)

var callbackClient = &http.Client{Timeout: 50 * time.Second}

// posts the job payload to the provided callback url & returns an error upon failure
func (q *Queue) dispatchJob(ctx context.Context, j *job.Job) error {
	if j.CallbackURL == "" {
		return fmt.Errorf("job %s has no callback url", j.ID)
	}
	body := map[string]any{
		"job_id":   j.ID,
		"status":   job.StatusProcessing,
		"payload":  j.Payload,
		"job_type": j.JobType,
	}

	b, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("queng: callback: marshal body: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.CallbackURL, bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("queng: callback error: job %s: %v", j.ID, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := callbackClient.Do(req)
	if err != nil {
		return fmt.Errorf("queng: callback: post: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("queng: callback: job %s: status %d", j.ID, resp.StatusCode)
	}
	return nil
}

// spawns workers goroutines with each calling runWorker in a loop,
// and waits for them all to exit when ctx is cancelled
func (q *Queue) runWorkerPool(ctx context.Context, workers int) {
	var wg sync.WaitGroup
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			q.runWorker(ctx, id)
		}(i)
	}
	wg.Wait()
}

// main goroutine worker loop
func (q *Queue) runWorker(ctx context.Context, workerID int) {
	for {
		if ctx.Err() != nil {
			return
		}

		jobID, err := q.redisClient.DequeueJob(ctx, 2*time.Second, q.cfg.QueueName)
		if err != nil {
			if errors.Is(err, cache.ErrNoJobs) {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			q.cfg.Logger.Printf("queng: worker %d: redis error: %v", workerID, err)
			continue
		}
		q.cfg.Logger.Printf("worker %d: dequeued job %s", workerID, jobID)
		j, err := q.db.GetJobByID(ctx, jobID)
		if err != nil {
			if errors.Is(err, db.ErrJobNotFound) {
				q.cfg.Logger.Printf("queng: worker %d: job %s not found", workerID, jobID)
				continue
			}
			q.cfg.Logger.Printf("db error: %v", err)
			return
		}

		claimedJob, err := q.db.ClaimJob(ctx, jobID, workerID)
		if err != nil {
			q.cfg.Logger.Printf("queng: worker %d: claim job %s: %v", workerID, jobID, err)
			continue
		}
		if !claimedJob {
			continue
		}

		callbackCtx, cancel := context.WithTimeout(context.Background(), *j.Timeout)
		callbackErr := q.dispatchJob(callbackCtx, j)
		cancel()

		if callbackErr != nil {
			if j.RetryCount < j.MaxRetries {
				delay := time.Duration(math.Pow(2, float64(j.RetryCount))) * time.Second
				nextRetryAt := time.Now().Add(delay)
				ok, err := q.db.MarkJobFailed(ctx, j.ID, workerID, nextRetryAt)
				if err != nil {
					q.cfg.Logger.Printf("queng: worker %d: mark job failed error %s: %v", workerID, j.ID, err)
					continue
				}
				if !ok {
					q.cfg.Logger.Printf("queng: worker %d: job %s was locked by another worker, skipping retry update", workerID, j.ID)
					continue
				}
			} else {
				ok, err := q.db.MarkJobDead(ctx, j.ID, workerID)
				if err != nil {
					q.cfg.Logger.Printf("queng: worker %d: mark job dead error %s: %v", workerID, j.ID, err)
					continue
				}
				if !ok {
					q.cfg.Logger.Printf("queng: worker %d: job %s was locked by another worker, skipping dead update", workerID, j.ID)
					continue
				}
			}
		} else {
			timeCompleted := time.Now()
			ok, err := q.db.MarkJobCompleted(ctx, j.ID, workerID, timeCompleted)
			if err != nil {
				q.cfg.Logger.Printf("queng: worker %d: mark job completed error %s: %v", workerID, j.ID, err)
				continue
			}
			if !ok {
				q.cfg.Logger.Printf("queng: worker %d: job %s was locked by another worker, skipping completion update", workerID, j.ID)
				continue
			}
		}

	}
}

// enqueues pending jobs every 5 seconds
func (q *Queue) runScheduler(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	q.cfg.Logger.Printf("queng: scheduler: running scheduler")
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			jobs, err := q.db.GetRunnableJobs(ctx)
			if err != nil {
				q.cfg.Logger.Printf("queng: scheduler db error: %v", err)
				continue
			}
			q.cfg.Logger.Printf("queng: scheduler: found %d runnable jobs", len(jobs))
			for _, j := range jobs {
				err := q.redisClient.EnqueueJob(ctx, q.cfg.QueueName, j.Priority, j.ID)
				if err != nil {
					q.cfg.Logger.Printf("queng: scheduler redis error: job ID %s: %v", j.ID, err)
				}
				q.cfg.Logger.Printf("queng: scheduler: enqueued job %s", j.ID)
			}
		}
	}
}

// ticks every minute and resets jobs stuck in processing state longer than JobTimeout
// handling workers that crashed mid-job
func (q *Queue) runStaleReaper(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoffTime := time.Now().Add(-q.cfg.JobTimeout)
			jobs, err := q.db.GetStaleJobs(ctx, cutoffTime)
			if err != nil {
				q.cfg.Logger.Printf("qeng: stale reaper error: fetch stale jobs: %v", err)
				continue
			}

			for _, j := range jobs {
				err := q.db.ResetStaleJobs(ctx, j.ID)
				if err != nil {
					q.cfg.Logger.Printf("queng: stale reaper error: reset stale job %s: %v", j.ID, err)
				}
			}
		}
	}
}
