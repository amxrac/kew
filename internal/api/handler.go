package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/db"
	"github.com/qatalystlimited/queue-engine/internal/job"
)

type Queuer interface {
	Enqueue(ctx context.Context, jobType, payload string, opts config.EnqueueOptions) (string, error)
	InspectJob(ctx context.Context, id string) (*job.Job, error)
	CancelJob(ctx context.Context, id string) error
	DeadJobs(ctx context.Context) ([]job.Job, error)
	UpdateJobPriority(ctx context.Context, jobID string, priority int) (*job.Job, error)
}

var ErrJobNotCancellable = errors.New("job not found or already terminal")

type Handler struct {
	queue Queuer
}

func NewHandler(q Queuer) *Handler {
	return &Handler{queue: q}
}

func (s *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", s.handleEnqueue)
	mux.HandleFunc("GET /jobs/{id}", s.handleInspect)
	mux.HandleFunc("DELETE /jobs/{id}", s.handleCancel)
	mux.HandleFunc("GET /jobs/dead", s.handleDead)
	mux.HandleFunc("PATCH /jobs/{id}/priority", s.handleUpdatePriority)
	return mux
}

func (s *Handler) Listen(addr string) error {
	return http.ListenAndServe(addr, s.Routes())
}

func (s *Handler) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	var req struct {
		JobType        string     `json:"job_type"`
		Payload        string     `json:"payload"`
		Priority       int        `json:"priority"`
		CallbackURL    string     `json:"callback_url"`
		TimeoutSeconds *int       `json:"timeout_seconds"`
		ScheduledAt    *time.Time `json:"scheduled_at"`
		MaxRetries     int        `json:"max_retries"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if req.JobType == "" {
		http.Error(w, "job_type is required", http.StatusBadRequest)
		return
	}
	if req.CallbackURL != "" {
		u, err := url.Parse(req.CallbackURL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			http.Error(w, "invalid callback_url", http.StatusBadRequest)
			return
		}
	}
	opts := config.EnqueueOptions{
		Priority:    req.Priority,
		MaxRetries:  req.MaxRetries,
		ScheduledAt: req.ScheduledAt,
		CallbackURL: req.CallbackURL,
	}
	if req.TimeoutSeconds != nil {
		t := time.Duration(*req.TimeoutSeconds) * time.Second
		opts.Timeout = &t
	}
	jobID, err := s.queue.Enqueue(r.Context(), req.JobType, req.Payload, opts)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"job_id": jobID})
}

func (s *Handler) handleInspect(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := s.queue.InspectJob(r.Context(), id)
	if err != nil {
		if errors.Is(err, db.ErrJobNotFound) {
			http.Error(w, fmt.Sprintf("job %s not found", id), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(j)
}

func (s *Handler) handleCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	err := s.queue.CancelJob(r.Context(), id)
	if err != nil {
		if errors.Is(err, ErrJobNotCancellable) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Handler) handleDead(w http.ResponseWriter, r *http.Request) {
	j, err := s.queue.DeadJobs(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(j)
}

func (s *Handler) handleUpdatePriority(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Priority int `json:"priority"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	j, err := s.queue.UpdateJobPriority(r.Context(), id, req.Priority)
	if err != nil {
		if errors.Is(err, db.ErrJobNotFound) {
			http.Error(w, fmt.Sprintf("job %s not found", id), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(j)
}
