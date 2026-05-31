package collector

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type HTTPCollector struct {
	endpoints []HTTPEndpoint
	client    *http.Client
}

type HTTPEndpoint struct {
	URL     string
	Method  string
	Headers map[string]string
	Timeout time.Duration
}

func NewHTTPCollector(endpoints []HTTPEndpoint) *HTTPCollector {
	return &HTTPCollector{
		endpoints: endpoints,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (h *HTTPCollector) Name() string {
	return "http"
}

func (h *HTTPCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	for _, endpoint := range h.endpoints {
		start := time.Now()
		statusCode, err := h.checkEndpoint(ctx, endpoint)
		duration := time.Since(start).Seconds()

		labels := map[string]string{
			"url":    endpoint.URL,
			"method": endpoint.Method,
		}

		metrics = append(metrics, models.Metric{
			Name:      "http_response_time_seconds",
			Value:     duration,
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		if err != nil {
			metrics = append(metrics, models.Metric{
				Name:      "http_up",
				Value:     0,
				Type:      "gauge",
				Timestamp: now,
				Labels:    labels,
			})
		} else {
			metrics = append(metrics, models.Metric{
				Name:      "http_up",
				Value:     1,
				Type:      "gauge",
				Timestamp: now,
				Labels:    labels,
			})

			labels["status_code"] = fmt.Sprintf("%d", statusCode)
			metrics = append(metrics, models.Metric{
				Name:      "http_status_code",
				Value:     float64(statusCode),
				Type:      "gauge",
				Timestamp: now,
				Labels:    labels,
			})
		}
	}

	return metrics, nil
}

func (h *HTTPCollector) checkEndpoint(ctx context.Context, endpoint HTTPEndpoint) (int, error) {
	req, err := http.NewRequestWithContext(ctx, endpoint.Method, endpoint.URL, nil)
	if err != nil {
		return 0, fmt.Errorf("create request: %w", err)
	}

	for k, v := range endpoint.Headers {
		req.Header.Set(k, v)
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	io.Copy(io.Discard, resp.Body)

	return resp.StatusCode, nil
}

func (h *HTTPCollector) Close() error {
	return nil
}
