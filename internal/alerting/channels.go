package alerting

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type WebhookChannel struct {
	url    string
	client *http.Client
}

func NewWebhookChannel(cfg map[string]interface{}) (*WebhookChannel, error) {
	url, ok := cfg["url"].(string)
	if !ok {
		return nil, fmt.Errorf("webhook url is required")
	}

	return &WebhookChannel{
		url: url,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}, nil
}

func (w *WebhookChannel) Send(ctx context.Context, alert models.AlertState) error {
	payload, err := json.Marshal(alert)
	if err != nil {
		return fmt.Errorf("marshal alert: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", w.url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := w.client.Do(req)
	if err != nil {
		return fmt.Errorf("send webhook: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}

	return nil
}

func (w *WebhookChannel) Close() error {
	return nil
}

type EmailChannel struct {
	smtpHost string
	smtpPort int
	from     string
	to       []string
}

func NewEmailChannel(cfg map[string]interface{}) (*EmailChannel, error) {
	return &EmailChannel{}, nil
}

func (e *EmailChannel) Send(ctx context.Context, alert models.AlertState) error {
	return nil
}

func (e *EmailChannel) Close() error {
	return nil
}

type SlackChannel struct {
	webhookURL string
	client     *http.Client
}

func NewSlackChannel(cfg map[string]interface{}) (*SlackChannel, error) {
	url, ok := cfg["webhook_url"].(string)
	if !ok {
		return nil, fmt.Errorf("slack webhook_url is required")
	}

	return &SlackChannel{
		webhookURL: url,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}, nil
}

func (s *SlackChannel) Send(ctx context.Context, alert models.AlertState) error {
	message := map[string]interface{}{
		"text": fmt.Sprintf("Alert: %s is %s (value: %.2f)", alert.RuleName, alert.State, alert.Value),
		"attachments": []map[string]interface{}{
			{
				"color": s.getColor(alert.State),
				"fields": []map[string]interface{}{
					{
						"title": "Rule",
						"value": alert.RuleName,
						"short": true,
					},
					{
						"title": "State",
						"value": alert.State,
						"short": true,
					},
					{
						"title": "Value",
						"value": fmt.Sprintf("%.2f", alert.Value),
						"short": true,
					},
				},
			},
		},
	}

	payload, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("marshal slack message: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", s.webhookURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("send slack message: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("slack returned status %d", resp.StatusCode)
	}

	return nil
}

func (s *SlackChannel) getColor(state string) string {
	switch state {
	case "firing":
		return "danger"
	case "resolved":
		return "good"
	default:
		return "warning"
	}
}

func (s *SlackChannel) Close() error {
	return nil
}
