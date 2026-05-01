package api

import (
	"net/http"

	"github.com/qatalystlimited/queue-engine/internal/queue"
)

type Server struct {
	queue *queue.Queue
}

func (s *Server) Routes() http.Handler {}
