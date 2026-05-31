package collector

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type CustomCollector struct {
	metrics []config.CustomMetric
}

func NewCustomCollector(metrics []config.CustomMetric) *CustomCollector {
	return &CustomCollector{
		metrics: metrics,
	}
}

func (c *CustomCollector) Name() string {
	return "custom"
}

func (c *CustomCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	allMetrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	for _, customMetric := range c.metrics {
		metrics, err := c.collectMetric(ctx, customMetric, now)
		if err != nil {
			fmt.Printf("collect custom metric %s: %v\n", customMetric.Name, err)
			continue
		}
		allMetrics = append(allMetrics, metrics...)
	}

	return allMetrics, nil
}

func (c *CustomCollector) collectMetric(ctx context.Context, cfg config.CustomMetric, timestamp int64) ([]models.Metric, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	parts := strings.Fields(cfg.Command)
	if len(parts) == 0 {
		return nil, fmt.Errorf("empty command")
	}

	cmd := exec.CommandContext(cmdCtx, parts[0], parts[1:]...)
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("execute command: %w", err)
	}

	value, err := c.parseOutput(string(output), cfg.Type)
	if err != nil {
		return nil, fmt.Errorf("parse output: %w", err)
	}

	metric := models.Metric{
		Name:      cfg.Name,
		Value:     value,
		Type:      cfg.Type,
		Timestamp: timestamp,
		Labels:    cfg.Labels,
	}

	return []models.Metric{metric}, nil
}

func (c *CustomCollector) parseOutput(output, metricType string) (float64, error) {
	output = strings.TrimSpace(output)

	if output == "" {
		return 0, fmt.Errorf("empty output")
	}

	lines := strings.Split(output, "\n")
	firstLine := strings.TrimSpace(lines[0])

	value, err := strconv.ParseFloat(firstLine, 64)
	if err != nil {
		return 0, fmt.Errorf("parse float: %w", err)
	}

	return value, nil
}

func (c *CustomCollector) Close() error {
	return nil
}

type ScriptCollector struct {
	scriptPath string
	interval   time.Duration
	labels     map[string]string
}

func NewScriptCollector(scriptPath string, interval time.Duration, labels map[string]string) *ScriptCollector {
	return &ScriptCollector{
		scriptPath: scriptPath,
		interval:   interval,
		labels:     labels,
	}
}

func (s *ScriptCollector) Name() string {
	return "script"
}

func (s *ScriptCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, s.scriptPath)
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("execute script: %w", err)
	}

	return s.parseScriptOutput(string(output))
}

func (s *ScriptCollector) parseScriptOutput(output string) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	lines := strings.Split(output, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		parts := strings.Fields(line)
		if len(parts) < 2 {
			continue
		}

		name := parts[0]
		valueStr := parts[1]

		value, err := strconv.ParseFloat(valueStr, 64)
		if err != nil {
			fmt.Printf("parse value for %s: %v\n", name, err)
			continue
		}

		labels := make(map[string]string)
		for k, v := range s.labels {
			labels[k] = v
		}

		if len(parts) > 2 {
			for i := 2; i < len(parts); i++ {
				kv := strings.SplitN(parts[i], "=", 2)
				if len(kv) == 2 {
					labels[kv[0]] = kv[1]
				}
			}
		}

		metric := models.Metric{
			Name:      name,
			Value:     value,
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		}
		metrics = append(metrics, metric)
	}

	return metrics, nil
}

func (s *ScriptCollector) Close() error {
	return nil
}

type PluginCollector struct {
	pluginPath string
	config     map[string]interface{}
}

func NewPluginCollector(pluginPath string, config map[string]interface{}) *PluginCollector {
	return &PluginCollector{
		pluginPath: pluginPath,
		config:     config,
	}
}

func (p *PluginCollector) Name() string {
	return "plugin"
}

func (p *PluginCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	return nil, fmt.Errorf("plugin collector not implemented")
}

func (p *PluginCollector) Close() error {
	return nil
}
