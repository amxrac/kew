package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/db"
)

func (q *Queue) runWorkerPool(ctx context.Context, workers int) {
	var wg sync.WaitGroup
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// runWorker method
		}(i)
	}
	wg.Wait()
}

// runs the handler for a registered job type
func (q *Queue) execute(ctx context.Context, jobType, payload string, timeout time.Duration) (err error) {
	defer func() {
		r := recover()
		if r != nil {
			err = fmt.Errorf("handler panicked during execution: %v", r)
		}
	}()

	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	q.mu.RLock()
	handler, ok := q.registry[jobType]
	q.mu.RUnlock()
	if !ok {
		return fmt.Errorf("invalid job type: %s", jobType)
	}

	return handler(ctx, payload)
}

func (q *Queue) runWorker(ctx context.Context, workerID int) {
	for {
		if ctx.Err() != nil {
			return
		}

		jobID, err := q.redisClient.DequeueJob(ctx, 2*time.Second, q.cfg.QueueName)
		if err != nil {
			if err.Error() == "no jobs available" {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			q.cfg.Logger.Printf("queng: worker %d: redis error: %v", workerID, err)
			continue
		}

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

		executeErr := q.execute(ctx, j.JobType, j.Payload, 30*time.Second)

		if executeErr != nil {
			if j.RetryCount < j.MaxRetries {
				delay := time.Duration(math.Pow(2, float64(j.RetryCount))) * time.Second
				nextRetryAt := time.Now().Add(delay)
s
			ok, err := q.db.MarkJobFailed(ctx, j.ID, workerID, j.RetryCount + 1, nextRetryAt, executeErr.Error())
			if err != nil {
				q.cfg.Logger.Printf("queng: worker %d: mark failed error %s: %v", workerID, j.ID, err)
			}
			if !ok {
				q.cfg.Logger.Printf("queng: worker %d: job %s was locked by another worker, skipping retry update", workerID, j.ID)
			}
		}

	}
}

// enqueues pending jobs every 5 seconds
func (q *Queue) runScheduler(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			jobs, err := q.db.FetchRunnableJobs(ctx)
			if err != nil {
				q.cfg.Logger.Printf("queng: scheduler db error: %v", err)
				continue
			}

			for _, j := range jobs {
				err := q.redisClient.EnqueueJob(ctx, q.cfg.QueueName, j.Priority, j.ID)
				if err != nil {
					q.cfg.Logger.Printf("queng: scheduler redis error: job ID %s: %v", j.ID, err)
				}
			}
		}
	}
}
