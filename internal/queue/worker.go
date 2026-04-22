package queue

import (
	"context"
	"sync"
	"time"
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

func (q *Queue) runWorker(ctx context.Context, workerID int) {}

func (q *Queue) runScheduler(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
}
