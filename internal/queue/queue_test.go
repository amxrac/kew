package queue

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/job"
)

type testWriter struct {
	t *testing.T
}

func (tw testWriter) Write(p []byte) (int, error) {
	tw.t.Log(string(p))
	return len(p), nil
}

func newTestQueue() *Queue {
	return New(config.Config{
		DSN:       "postgres://unused/test",
		RedisAddr: "localhost:6379",
		Workers:   1,
	})
}

// ---------------------------------------------------------------------------
// dispatchJob
// ---------------------------------------------------------------------------

func TestDispatchJob_EmptyCallbackURL_ReturnsError(t *testing.T) {
	q := newTestQueue()
	j := &job.Job{ID: "123", CallbackURL: ""}
	err := q.dispatchJob(context.Background(), j)
	if err == nil {
		t.Error("expected error for empty callback URL")
	}
}

func TestDispatchJob_PostsCorrectBody(t *testing.T) {
	var received map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	q := newTestQueue()
	j := &job.Job{
		ID:          "abc",
		JobType:     "send_email",
		Payload:     `{"to":"test@example.com"}`,
		Status:      job.StatusProcessing,
		CallbackURL: srv.URL,
	}

	if err := q.dispatchJob(context.Background(), j); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if received["job_id"] != "abc" {
		t.Errorf("expected job_id=abc, got %v", received["job_id"])
	}
	if received["job_type"] != "send_email" {
		t.Errorf("expected job_type=send_email, got %v", received["job_type"])
	}
	if received["payload"] != `{"to":"test@example.com"}` {
		t.Errorf("unexpected payload: %v", received["payload"])
	}
}

func TestDispatchJob_Non2xx_ReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	q := newTestQueue()
	j := &job.Job{ID: "xyz", CallbackURL: srv.URL}
	if err := q.dispatchJob(context.Background(), j); err == nil {
		t.Error("expected error for non-2xx response")
	}
}

func TestDispatchJob_ContextCancelled_ReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	q := newTestQueue()
	j := &job.Job{ID: "timeout", CallbackURL: srv.URL}
	if err := q.dispatchJob(ctx, j); err == nil {
		t.Error("expected error for cancelled context")
	}
}

func TestDispatchJob_SetsContentTypeHeader(t *testing.T) {
	var contentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentType = r.Header.Get("Content-Type")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	q := newTestQueue()
	j := &job.Job{ID: "hdr", CallbackURL: srv.URL}
	q.dispatchJob(context.Background(), j)

	if contentType != "application/json" {
		t.Errorf("expected Content-Type=application/json, got %q", contentType)
	}
}

// ---------------------------------------------------------------------------
// integration tests (require postgresql and redis running)
// ---------------------------------------------------------------------------

func TestIntegration_EnqueueAndDispatch(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	var dispatched map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&dispatched)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	q := New(config.Config{
		DSN:       "postgres://localhost:5432/qatalyst_test?sslmode=disable",
		RedisAddr: "localhost:6379",
		Workers:   1,
	})

	if err := q.Connect(ctx); err != nil {
		t.Skipf("skipping: cannot connect: %v", err)
	}
	defer q.Close()

	go q.Start(ctx)

	_, err := q.Enqueue(ctx, "test_job", `{"key":"val"}`, config.EnqueueOptions{
		CallbackURL: srv.URL,
		MaxRetries:  0,
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if dispatched != nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	if dispatched == nil {
		t.Fatal("job was never dispatched")
	}
	if dispatched["job_type"] != "test_job" {
		t.Errorf("unexpected job_type: %v", dispatched["job_type"])
	}
}
