package worker // worker contains the goroutines that process queued jobs.

import (
	"context" // context is used for persistence operations.
	"errors"  // errors creates simulated failures for retry demonstrations.
	"fmt"     // fmt prints worker activity to the terminal.
	"sync"    // sync provides WaitGroup.
	"time"    // time provides processing and retry delays.

	"goqueue/job"   // job provides Job and status constants.
	"goqueue/store" // store defines how workers persist job state.
)

const retryDelay = time.Second

// Result reports the outcome of processing one queued job.
// Status is empty when a persistence error leaves the outcome uncertain.
type Result struct {
	JobID    int
	WorkerID int
	Status   string
	Err      error
}

// StartPool starts workers consuming the same jobs channel (fan-out).
// Its returned channel combines their results (fan-in).
func StartPool(jobs <-chan job.Job, jobStore store.Store, workerCount int) <-chan Result {
	return startPool(jobs, jobStore, workerCount, executeJob, retryDelay)
}

func startPool(jobs <-chan job.Job, jobStore store.Store, workerCount int, execute func(job.Job) error, delay time.Duration) <-chan Result {
	if workerCount < 1 {
		panic("worker count must be positive")
	}
	results := make(chan Result)
	var wg sync.WaitGroup
	wg.Add(workerCount)
	for id := 1; id <= workerCount; id++ {
		go start(id, &wg, jobs, results, jobStore, execute, delay)
	}

	// The coordinator owns closure and waits for every sender to finish.
	go func() {
		wg.Wait()
		close(results)
	}()
	return results
}

// start runs one worker until the input channel is closed and drained.
func start(id int, wg *sync.WaitGroup, jobs <-chan job.Job, results chan<- Result, jobStore store.Store, execute func(job.Job) error, delay time.Duration) {
	defer wg.Done()

	fmt.Println("Worker", id, "started")

	for queuedJob := range jobs {
		results <- processWithRetries(id, queuedJob, jobStore, execute, delay)
	}

	fmt.Println("Worker", id, "stopped")
}

// processWithRetries executes one job until it succeeds or exhausts retries.
func processWithRetries(
	workerID int,
	queuedJob job.Job,
	jobStore store.Store,
	execute func(job.Job) error,
	delay time.Duration,
) Result {
	result := Result{JobID: queuedJob.ID, WorkerID: workerID}
	ctx := context.Background() // Worker persistence continues independently of the HTTP request that created the job.

	queuedJob.Status = job.Running
	queuedJob.Error = ""
	if err := jobStore.Update(ctx, queuedJob); err != nil {
		result.Err = fmt.Errorf("persist running state: %w", err)
		return result
	}

	for {
		fmt.Println("Worker", workerID, "processing", queuedJob.ID, "retry", queuedJob.RetryCount)

		err := execute(queuedJob)
		if err == nil {
			// An uncertain output write leaves the job recoverable. A replay
			// uses the same key whether PostgreSQL committed the write or not.
			if _, err := jobStore.RecordJobOutput(ctx, queuedJob.ID); err != nil {
				result.Err = fmt.Errorf("record job output: %w", err)
				return result
			}
			queuedJob.Status = job.Completed
			queuedJob.Error = ""
			if err := jobStore.Update(ctx, queuedJob); err != nil {
				result.Err = fmt.Errorf("persist completed state: %w", err)
				return result
			}
			result.Status = job.Completed
			return result
		}

		queuedJob.Error = err.Error()

		if queuedJob.RetryCount >= queuedJob.MaxRetries {
			queuedJob.Status = job.Failed
			if err := jobStore.Update(ctx, queuedJob); err != nil {
				result.Err = fmt.Errorf("persist failed state: %w", err)
				return result
			}
			result.Status = job.Failed
			result.Err = err
			return result
		}

		queuedJob.RetryCount++
		queuedJob.Status = job.Retrying
		if err := jobStore.Update(ctx, queuedJob); err != nil {
			result.Err = fmt.Errorf("persist retry state: %w", err)
			return result
		}
		fmt.Println("Worker", workerID, "retrying", queuedJob.ID, "attempt", queuedJob.RetryCount)

		if delay > 0 {
			time.Sleep(delay)
		}

		queuedJob.Status = job.Running
		if err := jobStore.Update(ctx, queuedJob); err != nil {
			result.Err = fmt.Errorf("persist running retry state: %w", err)
			return result
		}
	}
}

// executeJob simulates real job execution for this learning project.
func executeJob(queuedJob job.Job) error {
	time.Sleep(2 * time.Second)

	switch queuedJob.Type {
	case "fail":
		return errors.New("simulated permanent failure")
	case "flaky":
		if queuedJob.RetryCount == 0 {
			return errors.New("simulated temporary failure")
		}
	}

	return nil
}
