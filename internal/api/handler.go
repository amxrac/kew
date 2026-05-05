package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/db"
	"github.com/qatalystlimited/queue-engine/internal/queue"
)

type Handler struct {
	queue *queue.Queue
}

var ErrJobNotCancellable = errors.New("job not found or already terminal")

func (s *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", s.handleEnqueue)
	mux.HandleFunc("GET /jobs/{id}", s.handleInspect)
	mux.HandleFunc("DELETE /jobs/{id}", s.handleCancel)
	mux.HandleFunc("GET /jobs/dead", s.handleDead)

	return mux
}

func (s *Handler) Listen(addr string) error {
	return http.ListenAndServe(addr, s.Routes())
}

func NewHandler(q *queue.Queue) *Handler {
	return &Handler{queue: q}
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

	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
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
