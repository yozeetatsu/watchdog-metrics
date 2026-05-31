package collector

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type CPUCollector struct {
	cfg      config.CPUConfig
	lastStat cpu.TimesStat
}

func NewCPUCollector(cfg config.CPUConfig) *CPUCollector {
	return &CPUCollector{
		cfg: cfg,
	}
}

func (c *CPUCollector) Name() string {
	return "cpu"
}

func (c *CPUCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	if c.cfg.PerCore {
		perCPU, err := cpu.PercentWithContext(ctx, 0, true)
		if err != nil {
			return nil, fmt.Errorf("get per-cpu usage: %w", err)
		}

		for i, usage := range perCPU {
			metrics = append(metrics, models.Metric{
				Name:      "cpu_usage_percent",
				Value:     usage,
				Type:      "gauge",
				Timestamp: now,
				Labels: map[string]string{
					"cpu": fmt.Sprintf("cpu%d", i),
				},
			})
		}
	} else {
		totalUsage, err := cpu.PercentWithContext(ctx, 0, false)
		if err != nil {
			return nil, fmt.Errorf("get total cpu usage: %w", err)
		}

		if len(totalUsage) > 0 {
			metrics = append(metrics, models.Metric{
				Name:      "cpu_usage_percent",
				Value:     totalUsage[0],
				Type:      "gauge",
				Timestamp: now,
				Labels:    map[string]string{},
			})
		}
	}

	times, err := cpu.TimesWithContext(ctx, false)
	if err != nil {
		return nil, fmt.Errorf("get cpu times: %w", err)
	}

	if len(times) > 0 {
		t := times[0]
		metrics = append(metrics, models.Metric{
			Name:      "cpu_time_user",
			Value:     t.User,
			Type:      "counter",
			Timestamp: now,
			Labels:    map[string]string{},
		})
		metrics = append(metrics, models.Metric{
			Name:      "cpu_time_system",
			Value:     t.System,
			Type:      "counter",
			Timestamp: now,
			Labels:    map[string]string{},
		})
		metrics = append(metrics, models.Metric{
			Name:      "cpu_time_idle",
			Value:     t.Idle,
			Type:      "counter",
			Timestamp: now,
			Labels:    map[string]string{},
		})
	}

	info, err := cpu.InfoWithContext(ctx)
	if err == nil && len(info) > 0 {
		metrics = append(metrics, models.Metric{
			Name:      "cpu_count",
			Value:     float64(runtime.NumCPU()),
			Type:      "gauge",
			Timestamp: now,
			Labels:    map[string]string{},
		})
	}

	return metrics, nil
}

func (c *CPUCollector) Close() error {
	return nil
}
