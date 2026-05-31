package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/yozeetatsu/watchdog-metrics/internal/collector"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
	"github.com/yozeetatsu/watchdog-metrics/internal/storage"
)

type Server struct {
	cfg        config.AgentConfig
	storage    storage.Storage
	collectors *collector.Manager
	router     *mux.Router
	server     *http.Server
	mu         sync.RWMutex
}

func NewServer(cfg config.AgentConfig, store storage.Storage, collectors *collector.Manager) *Server {
	s := &Server{
		cfg:        cfg,
		storage:    store,
		collectors: collectors,
		router:     mux.NewRouter(),
	}

	s.setupRoutes()
	return s
}

func (s *Server) Start() error {
	if !s.cfg.Enabled {
		return nil
	}

	s.server = &http.Server{
		Addr:         s.cfg.ListenAddr,
		Handler:      s.router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	if s.cfg.TLSCert != "" && s.cfg.TLSKey != "" {
		return s.server.ListenAndServeTLS(s.cfg.TLSCert, s.cfg.TLSKey)
	}

	return s.server.ListenAndServe()
}

func (s *Server) Stop() error {
	if s.server == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return s.server.Shutdown(ctx)
}

func (s *Server) setupRoutes() {
	s.router.Use(s.authMiddleware)
	s.router.HandleFunc("/agent/metrics", s.handlePushMetrics).Methods("POST")
	s.router.HandleFunc("/agent/health", s.handleHealth).Methods("GET")
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthToken == "" {
			next.ServeHTTP(w, r)
			return
		}

		token := r.Header.Get("Authorization")
		if token != "Bearer "+s.cfg.AuthToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) handlePushMetrics(w http.ResponseWriter, r *http.Request) {
	var metrics []models.Metric
	if err := json.NewDecoder(r.Body).Decode(&metrics); err != nil {
		http.Error(w, fmt.Sprintf("decode metrics: %v", err), http.StatusBadRequest)
		return
	}

	if err := s.storage.WriteMetrics(r.Context(), metrics); err != nil {
		http.Error(w, fmt.Sprintf("write metrics: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "success",
		"written": len(metrics),
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
	})
}
