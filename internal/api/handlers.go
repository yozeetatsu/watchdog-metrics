package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/mux"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

func (s *Server) handleWriteMetrics(w http.ResponseWriter, r *http.Request) {
	var metrics []models.Metric
	if err := json.NewDecoder(r.Body).Decode(&metrics); err != nil {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("decode metrics: %v", err))
		return
	}

	if len(metrics) == 0 {
		s.writeError(w, http.StatusBadRequest, "no metrics provided")
		return
	}

	if err := s.storage.WriteMetrics(r.Context(), metrics); err != nil {
		s.writeError(w, http.StatusInternalServerError, fmt.Sprintf("write metrics: %v", err))
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":  "success",
		"written": len(metrics),
	})
}

func (s *Server) handleInstantQuery(w http.ResponseWriter, r *http.Request) {
	metric := r.URL.Query().Get("metric")
	if metric == "" {
		s.writeError(w, http.StatusBadRequest, "metric parameter is required")
		return
	}

	timeParam := r.URL.Query().Get("time")
	var queryTime int64
	if timeParam != "" {
		t, err := strconv.ParseInt(timeParam, 10, 64)
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "invalid time parameter")
			return
		}
		queryTime = t
	} else {
		queryTime = time.Now().Unix()
	}

	query := models.Query{
		Metric: metric,
		Start:  queryTime - 60,
		End:    queryTime,
		Labels: s.parseLabels(r),
	}

	series, err := s.storage.QueryMetrics(r.Context(), query)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	result := make([]map[string]interface{}, 0)
	for _, s := range series {
		if len(s.Points) > 0 {
			lastPoint := s.Points[len(s.Points)-1]
			result = append(result, map[string]interface{}{
				"metric": map[string]interface{}{
					"__name__": s.Name,
					"labels":   s.Labels,
				},
				"value": []interface{}{
					lastPoint.Timestamp,
					fmt.Sprintf("%.2f", lastPoint.Value),
				},
			})
		}
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "vector",
			"result":     result,
		},
	})
}

func (s *Server) handleRangeQuery(w http.ResponseWriter, r *http.Request) {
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

	stepStr := r.URL.Query().Get("step")
	var step int64 = 15
	if stepStr != "" {
		s, err := strconv.ParseInt(stepStr, 10, 64)
		if err == nil {
			step = s
		}
	}

	query := models.Query{
		Metric: metric,
		Start:  start,
		End:    end,
		Step:   step,
		Labels: s.parseLabels(r),
	}

	series, err := s.storage.QueryMetrics(r.Context(), query)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	result := make([]map[string]interface{}, 0)
	for _, s := range series {
		values := make([][]interface{}, 0)
		for _, point := range s.Points {
			values = append(values, []interface{}{
				point.Timestamp,
				fmt.Sprintf("%.2f", point.Value),
			})
		}

		result = append(result, map[string]interface{}{
			"metric": map[string]interface{}{
				"__name__": s.Name,
				"labels":   s.Labels,
			},
			"values": values,
		})
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "matrix",
			"result":     result,
		},
	})
}

func (s *Server) handleSeriesQuery(w http.ResponseWriter, r *http.Request) {
	labels := s.parseLabels(r)

	start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
	end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)

	if start == 0 {
		start = time.Now().Add(-1 * time.Hour).Unix()
	}
	if end == 0 {
		end = time.Now().Unix()
	}

	query := models.Query{
		Start:  start,
		End:    end,
		Labels: labels,
	}

	series, err := s.storage.QueryMetrics(r.Context(), query)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	result := make([]map[string]string, 0)
	for _, s := range series {
		seriesLabels := make(map[string]string)
		seriesLabels["__name__"] = s.Name
		for k, v := range s.Labels {
			seriesLabels[k] = v
		}
		result = append(result, seriesLabels)
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   result,
	})
}

func (s *Server) handleLabelNames(w http.ResponseWriter, r *http.Request) {
	names := []string{"__name__", "instance", "job", "device", "path", "interface", "cpu", "state"}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   names,
	})
}

func (s *Server) handleDeleteSeries(w http.ResponseWriter, r *http.Request) {
	s.writeError(w, http.StatusNotImplemented, "delete series not implemented")
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	s.writeError(w, http.StatusNotImplemented, "snapshot not implemented")
}

func (s *Server) handleTargets(w http.ResponseWriter, r *http.Request) {
	targets := []map[string]interface{}{
		{
			"discoveredLabels": map[string]string{
				"__address__": "localhost:9090",
				"__scheme__":  "http",
			},
			"labels": map[string]string{
				"instance": "localhost:9090",
				"job":      "watchdog",
			},
			"scrapePool": "watchdog",
			"scrapeUrl":  "http://localhost:9090/metrics",
			"health":     "up",
			"lastScrape": time.Now().Format(time.RFC3339),
		},
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"activeTargets":  targets,
			"droppedTargets": []interface{}{},
		},
	})
}

func (s *Server) parseLabels(r *http.Request) map[string]string {
	labels := make(map[string]string)
	for k, v := range r.URL.Query() {
		if k != "metric" && k != "start" && k != "end" && k != "step" && k != "time" && len(v) > 0 {
			labels[k] = v[0]
		}
	}
	return labels
}

func (s *Server) handleAlertManagerConfig(w http.ResponseWriter, r *http.Request) {
	config := map[string]interface{}{
		"alertmanagers": []map[string]interface{}{
			{
				"static_configs": []map[string]interface{}{
					{
						"targets": []string{},
					},
				},
			},
		},
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   config,
	})
}

func (s *Server) handleRuntimeInfo(w http.ResponseWriter, r *http.Request) {
	info := map[string]interface{}{
		"startTime":           time.Now().Add(-24 * time.Hour).Format(time.RFC3339),
		"CWD":                 "/opt/watchdog-metrics",
		"reloadConfigSuccess": true,
		"lastConfigTime":      time.Now().Format(time.RFC3339),
		"storageRetention":    "15d",
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   info,
	})
}

func (s *Server) handleBuildInfo(w http.ResponseWriter, r *http.Request) {
	info := map[string]string{
		"version":   "1.4.2",
		"revision":  "abc123def456",
		"branch":    "main",
		"buildUser": "yozeetatsu",
		"buildDate": "2024-01-15T10:30:00Z",
		"goVersion": "go1.21.5",
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   info,
	})
}

func (s *Server) handleFlags(w http.ResponseWriter, r *http.Request) {
	flags := map[string]string{
		"config.file":                    "/etc/watchdog/config.yaml",
		"storage.tsdb.path":              "/var/lib/watchdog/data",
		"storage.tsdb.retention.time":    "15d",
		"web.listen-address":             ":9090",
		"web.enable-lifecycle":           "false",
		"log.level":                      "info",
	}

	s.writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   flags,
	})
}
