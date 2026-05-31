package models

type Metric struct {
	Name      string            `json:"name"`
	Value     float64           `json:"value"`
	Type      string            `json:"type"`
	Timestamp int64             `json:"timestamp"`
	Labels    map[string]string `json:"labels"`
}

type MetricSeries struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels"`
	Points []DataPoint       `json:"points"`
}

type DataPoint struct {
	Timestamp int64   `json:"timestamp"`
	Value     float64 `json:"value"`
	Type      string  `json:"type"`
}

type Query struct {
	Metric string            `json:"metric"`
	Start  int64             `json:"start"`
	End    int64             `json:"end"`
	Labels map[string]string `json:"labels"`
	Step   int64             `json:"step"`
}

type AlertState struct {
	RuleName    string            `json:"rule_name"`
	State       string            `json:"state"`
	Value       float64           `json:"value"`
	Timestamp   int64             `json:"timestamp"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
}

type AlertRule struct {
	Name        string            `json:"name"`
	Metric      string            `json:"metric"`
	Condition   string            `json:"condition"`
	Threshold   float64           `json:"threshold"`
	Duration    int64             `json:"duration"`
	Severity    string            `json:"severity"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
}
