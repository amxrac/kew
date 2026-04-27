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
