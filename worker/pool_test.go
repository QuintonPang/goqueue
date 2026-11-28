package worker

import (
	"context"
	"errors"
	"testing"

	"goqueue/job"
	"goqueue/store"
)

func TestPoolCollectsAllResults(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryStore()
	jobs := make(chan job.Job, 3)
	for _, kind := range []string{"ok", "fail", "ok"} {
		queued := job.Job{Type: kind, Status: job.Pending}
		if err := s.Create(ctx, &queued); err != nil {
			t.Fatal(err)
		}
		jobs <- queued
	}
	close(jobs)

	execute := func(queued job.Job) error {
		if queued.Type == "fail" {
			return errors.New("simulated failure")
		}
		return nil
	}
	results := startPool(jobs, s, 3, execute, 0)
	seen := make(map[int]bool)
	for result := range results {
		if seen[result.JobID] {
			t.Fatalf("duplicate result for job %d", result.JobID)
		}
		seen[result.JobID] = true
		stored, found, err := s.Get(ctx, result.JobID)
		if err != nil || !found || stored.Status != result.Status {
			t.Fatalf("result does not match persisted job: %+v", result)
		}
		if stored.Type == "fail" {
			if result.Status != job.Failed || result.Err == nil {
				t.Fatalf("expected failure, got %+v", result)
			}
		} else if result.Status != job.Completed || result.Err != nil {
			t.Fatalf("expected success, got %+v", result)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("expected 3 results, got %d", len(seen))
	}
}

func TestPoolClosesWithNoJobs(t *testing.T) {
	jobs := make(chan job.Job)
	close(jobs)
	results := startPool(jobs, store.NewMemoryStore(), 3, nil, 0)
	if _, open := <-results; open {
		t.Fatal("expected closed results channel")
	}
}

func TestPoolReportsOutOfOrderCompletion(t *testing.T) {
	s := store.NewMemoryStore()
	jobs := make(chan job.Job, 2)
	for i := 0; i < 2; i++ {
		queued := job.Job{Status: job.Pending}
		if err := s.Create(context.Background(), &queued); err != nil {
			t.Fatal(err)
		}
		jobs <- queued
	}
	close(jobs)

	releaseFirst := make(chan struct{})
	execute := func(queued job.Job) error {
		if queued.ID == 1 {
			<-releaseFirst
		}
		return nil
	}
	results := startPool(jobs, s, 2, execute, 0)
	first := <-results
	close(releaseFirst)
	second := <-results
	if first.JobID != 2 || second.JobID != 1 {
		t.Fatalf("expected completion order 2, 1; got %d, %d", first.JobID, second.JobID)
	}
	if _, open := <-results; open {
		t.Fatal("expected results to close after both workers exit")
	}
}

func TestPoolReportsUncertainPersistenceOutcome(t *testing.T) {
	s := &lostCompletionStore{MemoryStore: store.NewMemoryStore(), loseCompletion: true}
	queued := job.Job{Status: job.Pending}
	if err := s.Create(context.Background(), &queued); err != nil {
		t.Fatal(err)
	}
	jobs := make(chan job.Job, 1)
	jobs <- queued
	close(jobs)

	results := startPool(jobs, s, 1, func(job.Job) error { return nil }, 0)
	result := <-results
	if result.JobID != queued.ID || result.Err == nil || result.Status != "" {
		t.Fatalf("expected uncertain outcome, got %+v", result)
	}
	if _, open := <-results; open {
		t.Fatal("expected results to close")
	}
}
