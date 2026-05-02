package api

import (
	"encoding/json"
	"net/http"
	"net/url"
	"time"

	"github.com/qatalystlimited/queue-engine/internal/config"
	"github.com/qatalystlimited/queue-engine/internal/queue"
)

type Server struct {
	queue *queue.Queue
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", s.handleEnqueue)
	return mux
}

func (s *Server) Listen(addr string) error {
	return http.ListenAndServe(addr, s.Routes())
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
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
