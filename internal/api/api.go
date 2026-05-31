package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/mux"
	"github.com/yozeetatsu/watchdog-metrics/internal/alerting"
	"github.com/yozeetatsu/watchdog-metrics/internal/collector"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
	"github.com/yozeetatsu/watchdog-metrics/internal/storage"
)

type Server struct {
	cfg        config.APIConfig
	storage    storage.Storage
	collectors *collector.Manager
	alerting   *alerting.Manager
	router     *mux.Router
}

func NewServer(cfg config.APIConfig, store storage.Storage, collectors *collector.Manager, alertMgr *alerting.Manager) *Server {
	s := &Server{
		cfg:        cfg,
		storage:    store,
		collectors: collectors,
		alerting:   alertMgr,
		router:     mux.NewRouter(),
	}

	s.setupRoutes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.router
}

func (s *Server) setupRoutes() {
	s.router.HandleFunc("/api/v1/query", s.handleQuery).Methods("GET", "POST")
	s.router.HandleFunc("/api/v1/query_range", s.handleQueryRange).Methods("GET", "POST")
	s.router.HandleFunc("/api/v1/metrics", s.handleMetrics).Methods("GET")
	s.router.HandleFunc("/api/v1/labels/{name}/values", s.handleLabelValues).Methods("GET")
	s.router.HandleFunc("/api/v1/alerts", s.handleAlerts).Methods("GET")
	s.router.HandleFunc("/api/v1/rules", s.handleRules).Methods("GET")
	s.router.HandleFunc("/api/v1/collectors", s.handleCollectors).Methods("GET")
	s.router.HandleFunc("/health", s.handleHealth).Methods("GET")
	s.router.HandleFunc("/ready", s.handleReady).Methods("GET")
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	metric := r.URL.Query().Get("metric")
	if metric == "" {
		s.writeError(w, http.StatusBadRequest, "metric parameter is required")
		return
	}

	now := time.Now()
	query := models.Query{
		Metric: metric,
		Start:  now.Add(-5 * time.Minute).Unix(),
		End:    now.Unix(),
		Labels: make(map[string]string),
	}

	series, err := s.storage.QueryMetrics(r.Context(), query)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   series,
	})
}

func (s *Server) handleQueryRange(w http.ResponseWriter, r *http.Request) {
	metric := r.URL.Query().Get("metric")
	if metric == "" {
		s.writeError(w, http.StatusBadRequest, "metric parameter is required")
		return
	}

	start, err := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid start parameter")
		return
	}

	end, err := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid end parameter")
		return
	}

	query := models.Query{
		Metric: metric,
		Start:  start,
		End:    end,
		Labels: make(map[string]string),
	}

	series, err := s.storage.QueryMetrics(r.Context(), query)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   series,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	names, err := s.storage.GetMetricNames(r.Context())
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   names,
	})
}

func (s *Server) handleLabelValues(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	labelName := vars["name"]

	values, err := s.storage.GetLabelValues(r.Context(), labelName)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   values,
	})
}

func (s *Server) handleAlerts(w http.ResponseWriter, r *http.Request) {
	filters := make(map[string]string)
	for k, v := range r.URL.Query() {
		if len(v) > 0 {
			filters[k] = v[0]
		}
	}

	states, err := s.storage.GetAlertStates(r.Context(), filters)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   states,
	})
}

func (s *Server) handleRules(w http.ResponseWriter, r *http.Request) {
	rules := s.alerting.GetRules()

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   rules,
	})
}

func (s *Server) handleCollectors(w http.ResponseWriter, r *http.Request) {
	collectors := s.collectors.GetCollectors()

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   collectors,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "healthy",
	})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "ready",
	})
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (s *Server) writeError(w http.ResponseWriter, status int, message string) {
	s.writeJSON(w, status, map[string]interface{}{
		"status": "error",
		"error":  message,
	})
}
