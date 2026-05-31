package alerting

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
	"github.com/yozeetatsu/watchdog-metrics/internal/storage"
)

type Manager struct {
	cfg      config.AlertingConfig
	storage  storage.Storage
	rules    []models.AlertRule
	channels []NotificationChannel
	states   map[string]*alertState
	mu       sync.RWMutex
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

type alertState struct {
	rule      models.AlertRule
	firing    bool
	value     float64
	since     time.Time
	lastSent  time.Time
}

type NotificationChannel interface {
	Send(ctx context.Context, alert models.AlertState) error
	Close() error
}

func NewManager(cfg config.AlertingConfig, store storage.Storage) *Manager {
	m := &Manager{
		cfg:      cfg,
		storage:  store,
		rules:    make([]models.AlertRule, 0),
		channels: make([]NotificationChannel, 0),
		states:   make(map[string]*alertState),
		stopCh:   make(chan struct{}),
	}

	for _, rule := range cfg.Rules {
		m.rules = append(m.rules, models.AlertRule{
			Name:        rule.Name,
			Metric:      rule.Metric,
			Condition:   rule.Condition,
			Threshold:   rule.Threshold,
			Duration:    int64(rule.Duration.Seconds()),
			Severity:    rule.Severity,
			Labels:      rule.Labels,
			Annotations: rule.Annotations,
		})
	}

	for _, ch := range cfg.Channels {
		channel, err := m.createChannel(ch)
		if err != nil {
			fmt.Printf("create notification channel %s: %v\n", ch.Name, err)
			continue
		}
		m.channels = append(m.channels, channel)
	}

	return m
}

func (m *Manager) Start(ctx context.Context) error {
	if !m.cfg.Enabled {
		return nil
	}

	m.wg.Add(1)
	go m.evaluationLoop(ctx)

	return nil
}

func (m *Manager) Stop() {
	close(m.stopCh)
	m.wg.Wait()

	for _, ch := range m.channels {
		ch.Close()
	}
}

func (m *Manager) evaluationLoop(ctx context.Context) {
	defer m.wg.Done()

	ticker := time.NewTicker(m.cfg.EvalInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.evaluate(ctx)
		case <-m.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (m *Manager) evaluate(ctx context.Context) {
	for _, rule := range m.rules {
		m.evaluateRule(ctx, rule)
	}
}

func (m *Manager) evaluateRule(ctx context.Context, rule models.AlertRule) {
	now := time.Now()
	query := models.Query{
		Metric: rule.Metric,
		Start:  now.Add(-5 * time.Minute).Unix(),
		End:    now.Unix(),
		Labels: rule.Labels,
	}

	series, err := m.storage.QueryMetrics(ctx, query)
	if err != nil {
		fmt.Printf("query metrics for rule %s: %v\n", rule.Name, err)
		return
	}

	if len(series) == 0 {
		return
	}

	for _, s := range series {
		if len(s.Points) == 0 {
			continue
		}

		lastPoint := s.Points[len(s.Points)-1]
		firing := m.checkCondition(rule.Condition, lastPoint.Value, rule.Threshold)

		stateKey := fmt.Sprintf("%s:%v", rule.Name, s.Labels)
		m.mu.Lock()
		state, exists := m.states[stateKey]
		if !exists {
			state = &alertState{
				rule:   rule,
				firing: false,
			}
			m.states[stateKey] = state
		}

		if firing && !state.firing {
			state.firing = true
			state.since = now
			state.value = lastPoint.Value
		} else if !firing && state.firing {
			state.firing = false
		}

		if state.firing && now.Sub(state.since) >= time.Duration(rule.Duration)*time.Second {
			if now.Sub(state.lastSent) >= 5*time.Minute {
				m.sendAlert(ctx, rule, s.Labels, lastPoint.Value)
				state.lastSent = now
			}
		}
		m.mu.Unlock()
	}
}

func (m *Manager) checkCondition(condition string, value, threshold float64) bool {
	switch condition {
	case ">":
		return value > threshold
	case ">=":
		return value >= threshold
	case "<":
		return value < threshold
	case "<=":
		return value <= threshold
	case "==":
		return value == threshold
	case "!=":
		return value != threshold
	default:
		return false
	}
}

func (m *Manager) sendAlert(ctx context.Context, rule models.AlertRule, labels map[string]string, value float64) {
	alertState := models.AlertState{
		RuleName:    rule.Name,
		State:       "firing",
		Value:       value,
		Timestamp:   time.Now().Unix(),
		Labels:      labels,
		Annotations: rule.Annotations,
	}

	if err := m.storage.WriteAlertState(ctx, alertState); err != nil {
		fmt.Printf("write alert state: %v\n", err)
	}

	for _, ch := range m.channels {
		if err := ch.Send(ctx, alertState); err != nil {
			fmt.Printf("send alert via channel: %v\n", err)
		}
	}
}

func (m *Manager) createChannel(cfg config.NotificationChannel) (NotificationChannel, error) {
	switch cfg.Type {
	case "webhook":
		return NewWebhookChannel(cfg.Config)
	case "email":
		return NewEmailChannel(cfg.Config)
	case "slack":
		return NewSlackChannel(cfg.Config)
	default:
		return nil, fmt.Errorf("unknown channel type: %s", cfg.Type)
	}
}

func (m *Manager) GetRules() []models.AlertRule {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.rules
}
