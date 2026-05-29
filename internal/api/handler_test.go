package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/db"
	"github.com/qatalystlimited/queue-engine/internal/job"
)

// ---------------------------------------------------------------------------
// Mock
// ---------------------------------------------------------------------------

type mockQueue struct {
	enqueue           func(context.Context, string, string, config.EnqueueOptions) (string, error)
	inspectJob        func(context.Context, string) (*job.Job, error)
	cancelJob         func(context.Context, string) error
	deadJobs          func(context.Context) ([]job.Job, error)
	updateJobPriority func(context.Context, string, int) (*job.Job, error)
}

func (m *mockQueue) UpdateJobPriority(ctx context.Context, id string, priority int) (*job.Job, error) {
	return m.updateJobPriority(ctx, id, priority)
}
func (m *mockQueue) Enqueue(ctx context.Context, jobType, payload string, opts config.EnqueueOptions) (string, error) {
	return m.enqueue(ctx, jobType, payload, opts)
}
func (m *mockQueue) InspectJob(ctx context.Context, id string) (*job.Job, error) {
	return m.inspectJob(ctx, id)
}
func (m *mockQueue) CancelJob(ctx context.Context, id string) error {
	return m.cancelJob(ctx, id)
}
func (m *mockQueue) DeadJobs(ctx context.Context) ([]job.Job, error) {
	return m.deadJobs(ctx)
}

func newTestHandler(q *mockQueue) http.Handler {
	return NewHandler(q).Routes()
}

// ---------------------------------------------------------------------------
// POST /jobs — handleEnqueue
// ---------------------------------------------------------------------------

func TestHandleEnqueue_Success(t *testing.T) {
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, _ config.EnqueueOptions) (string, error) {
			return "job-123", nil
		},
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"send_email","payload":"{}"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	var resp map[string]string
	json.NewDecoder(rec.Body).Decode(&resp)
	if resp["job_id"] != "job-123" {
		t.Errorf("unexpected job_id: %v", resp["job_id"])
	}
}

func TestHandleEnqueue_MissingJobType(t *testing.T) {
	q := &mockQueue{}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"payload":"x"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rec.Code)
	}
}

func TestHandleEnqueue_InvalidBody(t *testing.T) {
	q := &mockQueue{}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`not json`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rec.Code)
	}
}

func TestHandleEnqueue_InvalidCallbackURL(t *testing.T) {
	q := &mockQueue{}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"x","callback_url":"not-a-url"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rec.Code)
	}
}

func TestHandleEnqueue_ValidCallbackURL(t *testing.T) {
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, _ config.EnqueueOptions) (string, error) {
			return "job-1", nil
		},
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"x","callback_url":"https://example.com/cb"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Errorf("expected 202, got %d", rec.Code)
	}
}

func TestHandleEnqueue_QueueError(t *testing.T) {
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, _ config.EnqueueOptions) (string, error) {
			return "", errors.New("db unavailable")
		},
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"x"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}

func TestHandleEnqueue_TimeoutSeconds(t *testing.T) {
	var capturedOpts config.EnqueueOptions
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, opts config.EnqueueOptions) (string, error) {
			capturedOpts = opts
			return "job-1", nil
		},
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"x","timeout_seconds":30}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	if capturedOpts.Timeout == nil || *capturedOpts.Timeout != 30*time.Second {
		t.Errorf("expected timeout 30s, got %v", capturedOpts.Timeout)
	}
}

func TestHandleEnqueue_NilTimeoutSeconds(t *testing.T) {
	var capturedOpts config.EnqueueOptions
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, opts config.EnqueueOptions) (string, error) {
			capturedOpts = opts
			return "job-1", nil
		},
	}
	// timeout_seconds omitted — opts.Timeout must remain nil
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"x"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if capturedOpts.Timeout != nil {
		t.Errorf("expected nil timeout, got %v", capturedOpts.Timeout)
	}
}

func TestHandleEnqueue_PassesOptionsThrough(t *testing.T) {
	var capturedOpts config.EnqueueOptions
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, opts config.EnqueueOptions) (string, error) {
			capturedOpts = opts
			return "job-1", nil
		},
	}
	body := `{"job_type":"x","priority":5,"max_retries":3,"callback_url":"https://cb.example.com"}`
	req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(body))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	if capturedOpts.Priority != 5 {
		t.Errorf("expected priority 5, got %d", capturedOpts.Priority)
	}
	if capturedOpts.MaxRetries != 3 {
		t.Errorf("expected max_retries 3, got %d", capturedOpts.MaxRetries)
	}
	if capturedOpts.CallbackURL != "https://cb.example.com" {
		t.Errorf("unexpected callback_url: %s", capturedOpts.CallbackURL)
	}
}

func TestHandleEnqueue_ContentTypeJSON(t *testing.T) {
	q := &mockQueue{
		enqueue: func(_ context.Context, _, _ string, _ config.EnqueueOptions) (string, error) {
			return "job-1", nil
		},
	}
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"job_type":"x"}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	ct := rec.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", ct)
	}
}

// ---------------------------------------------------------------------------
// GET /jobs/{id} — handleInspect
// ---------------------------------------------------------------------------

func TestHandleInspect_Found(t *testing.T) {
	expected := &job.Job{ID: "abc", JobType: "send_email"}
	q := &mockQueue{
		inspectJob: func(_ context.Context, id string) (*job.Job, error) {
			if id != "abc" {
				t.Errorf("unexpected id passed to InspectJob: %s", id)
			}
			return expected, nil
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/abc", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var got job.Job
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if got.ID != "abc" || got.JobType != "send_email" {
		t.Errorf("unexpected job in response: %+v", got)
	}
}

func TestHandleInspect_NotFound(t *testing.T) {
	q := &mockQueue{
		inspectJob: func(_ context.Context, _ string) (*job.Job, error) {
			return nil, db.ErrJobNotFound
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/missing", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", rec.Code)
	}
}

func TestHandleInspect_InternalError(t *testing.T) {
	q := &mockQueue{
		inspectJob: func(_ context.Context, _ string) (*job.Job, error) {
			return nil, errors.New("unexpected db error")
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/abc", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}

func TestHandleInspect_ContentTypeJSON(t *testing.T) {
	q := &mockQueue{
		inspectJob: func(_ context.Context, _ string) (*job.Job, error) {
			return &job.Job{ID: "abc"}, nil
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/abc", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	ct := rec.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", ct)
	}
}

// ---------------------------------------------------------------------------
// DELETE /jobs/{id} — handleCancel
// ---------------------------------------------------------------------------

func TestHandleCancel_Success(t *testing.T) {
	q := &mockQueue{
		cancelJob: func(_ context.Context, id string) error {
			if id != "abc" {
				t.Errorf("unexpected id passed to CancelJob: %s", id)
			}
			return nil
		},
	}
	req := httptest.NewRequest(http.MethodDelete, "/jobs/abc", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rec.Code)
	}
}

func TestHandleCancel_NotCancellable(t *testing.T) {
	q := &mockQueue{
		cancelJob: func(_ context.Context, _ string) error {
			return ErrJobNotCancellable
		},
	}
	req := httptest.NewRequest(http.MethodDelete, "/jobs/abc", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Errorf("expected 409, got %d", rec.Code)
	}
}

func TestHandleCancel_InternalError(t *testing.T) {
	q := &mockQueue{
		cancelJob: func(_ context.Context, _ string) error {
			return errors.New("db error")
		},
	}
	req := httptest.NewRequest(http.MethodDelete, "/jobs/abc", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}

// ---------------------------------------------------------------------------
// GET /jobs/dead — handleDead
// ---------------------------------------------------------------------------

func TestHandleDead_ReturnsList(t *testing.T) {
	jobs := []job.Job{
		{ID: "x", JobType: "send_email"},
		{ID: "y", JobType: "process_payment"},
	}
	q := &mockQueue{
		deadJobs: func(_ context.Context) ([]job.Job, error) { return jobs, nil },
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/dead", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var got []*job.Job
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 jobs, got %d", len(got))
	}
	if got[0].ID != "x" || got[1].ID != "y" {
		t.Errorf("unexpected jobs: %+v", got)
	}
}

func TestHandleDead_Empty(t *testing.T) {
	q := &mockQueue{
		deadJobs: func(_ context.Context) ([]job.Job, error) { return nil, nil },
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/dead", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rec.Code)
	}
}

func TestHandleDead_Error(t *testing.T) {
	q := &mockQueue{
		deadJobs: func(_ context.Context) ([]job.Job, error) {
			return nil, errors.New("db error")
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/dead", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}

func TestHandleDead_ContentTypeJSON(t *testing.T) {
	q := &mockQueue{
		deadJobs: func(_ context.Context) ([]job.Job, error) { return nil, nil },
	}
	req := httptest.NewRequest(http.MethodGet, "/jobs/dead", nil)
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	ct := rec.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", ct)
	}
}

// ---------------------------------------------------------------------------
// PATCH /jobs/{id}/priority — handleUpdatePriority
// ---------------------------------------------------------------------------

func TestHandleUpdatePriority_Success(t *testing.T) {
	q := &mockQueue{
		updateJobPriority: func(_ context.Context, id string, priority int) (*job.Job, error) {
			return &job.Job{ID: id, Priority: priority}, nil
		},
	}
	req := httptest.NewRequest(http.MethodPatch, "/jobs/abc/priority",
		strings.NewReader(`{"priority":10}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var got job.Job
	json.NewDecoder(rec.Body).Decode(&got)
	if got.Priority != 10 {
		t.Errorf("expected priority 10, got %d", got.Priority)
	}
}

func TestHandleUpdatePriority_NotFound(t *testing.T) {
	q := &mockQueue{
		updateJobPriority: func(_ context.Context, _ string, _ int) (*job.Job, error) {
			return nil, db.ErrJobNotFound
		},
	}
	req := httptest.NewRequest(http.MethodPatch, "/jobs/abc/priority",
		strings.NewReader(`{"priority":10}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", rec.Code)
	}
}

func TestHandleUpdatePriority_InvalidBody(t *testing.T) {
	q := &mockQueue{}
	req := httptest.NewRequest(http.MethodPatch, "/jobs/abc/priority",
		strings.NewReader(`not json`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rec.Code)
	}
}

func TestHandleUpdatePriority_InternalError(t *testing.T) {
	q := &mockQueue{
		updateJobPriority: func(_ context.Context, _ string, _ int) (*job.Job, error) {
			return nil, errors.New("db error")
		},
	}
	req := httptest.NewRequest(http.MethodPatch, "/jobs/abc/priority",
		strings.NewReader(`{"priority":10}`))
	rec := httptest.NewRecorder()
	newTestHandler(q).ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", rec.Code)
	}
}
