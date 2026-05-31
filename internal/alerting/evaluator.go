package alerting

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type Evaluator struct {
	rules      []models.AlertRule
	states     map[string]*RuleState
	mu         sync.RWMutex
	queryFunc  QueryFunc
	notifyFunc NotifyFunc
}

type QueryFunc func(ctx context.Context, query models.Query) ([]models.MetricSeries, error)
type NotifyFunc func(ctx context.Context, alert models.AlertState) error

type RuleState struct {
	Rule         models.AlertRule
	Active       bool
	FiringSince  time.Time
	LastEval     time.Time
	LastValue    float64
	EvalCount    int64
	FireCount    int64
	ResolveCount int64
}

func NewEvaluator(rules []models.AlertRule, queryFunc QueryFunc, notifyFunc NotifyFunc) *Evaluator {
	return &Evaluator{
		rules:      rules,
		states:     make(map[string]*RuleState),
		queryFunc:  queryFunc,
		notifyFunc: notifyFunc,
	}
}

func (e *Evaluator) Evaluate(ctx context.Context) error {
	for _, rule := range e.rules {
		if err := e.evaluateRule(ctx, rule); err != nil {
			fmt.Printf("evaluate rule %s: %v\n", rule.Name, err)
		}
	}
	return nil
}

func (e *Evaluator) evaluateRule(ctx context.Context, rule models.AlertRule) error {
	now := time.Now()

	query := models.Query{
		Metric: rule.Metric,
		Start:  now.Add(-5 * time.Minute).Unix(),
		End:    now.Unix(),
		Labels: rule.Labels,
	}

	series, err := e.queryFunc(ctx, query)
	if err != nil {
		return fmt.Errorf("query metrics: %w", err)
	}

	for _, s := range series {
		if len(s.Points) == 0 {
			continue
		}

		stateKey := e.getStateKey(rule.Name, s.Labels)
		state := e.getOrCreateState(stateKey, rule)

		lastPoint := s.Points[len(s.Points)-1]
		state.LastValue = lastPoint.Value
		state.LastEval = now
		state.EvalCount++

		shouldFire := e.checkCondition(rule.Condition, lastPoint.Value, rule.Threshold)

		if shouldFire && !state.Active {
			state.Active = true
			state.FiringSince = now
		} else if !shouldFire && state.Active {
			duration := now.Sub(state.FiringSince)
			if duration >= time.Duration(rule.Duration)*time.Second {
				e.resolveAlert(ctx, rule, s.Labels, lastPoint.Value)
				state.ResolveCount++
			}
			state.Active = false
		}

		if state.Active {
			duration := now.Sub(state.FiringSince)
			if duration >= time.Duration(rule.Duration)*time.Second {
				e.fireAlert(ctx, rule, s.Labels, lastPoint.Value)
				state.FireCount++
			}
		}
	}

	return nil
}

func (e *Evaluator) checkCondition(condition string, value, threshold float64) bool {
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

func (e *Evaluator) fireAlert(ctx context.Context, rule models.AlertRule, labels map[string]string, value float64) {
	alert := models.AlertState{
		RuleName:    rule.Name,
		State:       "firing",
		Value:       value,
		Timestamp:   time.Now().Unix(),
		Labels:      labels,
		Annotations: rule.Annotations,
	}

	if err := e.notifyFunc(ctx, alert); err != nil {
		fmt.Printf("notify alert: %v\n", err)
	}
}

func (e *Evaluator) resolveAlert(ctx context.Context, rule models.AlertRule, labels map[string]string, value float64) {
	alert := models.AlertState{
		RuleName:    rule.Name,
		State:       "resolved",
		Value:       value,
		Timestamp:   time.Now().Unix(),
		Labels:      labels,
		Annotations: rule.Annotations,
	}

	if err := e.notifyFunc(ctx, alert); err != nil {
		fmt.Printf("notify resolved alert: %v\n", err)
	}
}

func (e *Evaluator) getStateKey(ruleName string, labels map[string]string) string {
	return fmt.Sprintf("%s:%v", ruleName, labels)
}

func (e *Evaluator) getOrCreateState(key string, rule models.AlertRule) *RuleState {
	e.mu.Lock()
	defer e.mu.Unlock()

	state, exists := e.states[key]
	if !exists {
		state = &RuleState{
			Rule:   rule,
			Active: false,
		}
		e.states[key] = state
	}

	return state
}

func (e *Evaluator) GetStates() map[string]*RuleState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	states := make(map[string]*RuleState)
	for k, v := range e.states {
		states[k] = v
	}
	return states
}

func (e *Evaluator) GetRuleState(ruleName string) []*RuleState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	states := make([]*RuleState, 0)
	for key, state := range e.states {
		if state.Rule.Name == ruleName {
			states = append(states, state)
		}
		_ = key
	}
	return states
}

func (e *Evaluator) ResetState(ruleName string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	toDelete := make([]string, 0)
	for key, state := range e.states {
		if state.Rule.Name == ruleName {
			toDelete = append(toDelete, key)
		}
	}

	for _, key := range toDelete {
		delete(e.states, key)
	}
}

type ExpressionEvaluator struct {
	expr string
}

func NewExpressionEvaluator(expr string) *ExpressionEvaluator {
	return &ExpressionEvaluator{
		expr: expr,
	}
}

func (e *ExpressionEvaluator) Evaluate(ctx context.Context, data map[string]float64) (float64, error) {
	return 0, fmt.Errorf("expression evaluation not implemented")
}

type ThresholdEvaluator struct {
	threshold float64
	operator  string
}

func NewThresholdEvaluator(threshold float64, operator string) *ThresholdEvaluator {
	return &ThresholdEvaluator{
		threshold: threshold,
		operator:  operator,
	}
}

func (t *ThresholdEvaluator) Evaluate(value float64) bool {
	switch t.operator {
	case ">":
		return value > t.threshold
	case ">=":
		return value >= t.threshold
	case "<":
		return value < t.threshold
	case "<=":
		return value <= t.threshold
	case "==":
		return value == t.threshold
	case "!=":
		return value != t.threshold
	default:
		return false
	}
}
