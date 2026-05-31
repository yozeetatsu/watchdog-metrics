package collector

import (
	"context"
	"time"

	"github.com/shirou/gopsutil/v3/mem"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type MemoryCollector struct {
	cfg config.MemoryConfig
}

func NewMemoryCollector(cfg config.MemoryConfig) *MemoryCollector {
	return &MemoryCollector{
		cfg: cfg,
	}
}

func (m *MemoryCollector) Name() string {
	return "memory"
}

func (m *MemoryCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	vmem, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return nil, err
	}

	metrics = append(metrics, models.Metric{
		Name:      "memory_total_bytes",
		Value:     float64(vmem.Total),
		Type:      "gauge",
		Timestamp: now,
		Labels:    map[string]string{},
	})

	metrics = append(metrics, models.Metric{
		Name:      "memory_used_bytes",
		Value:     float64(vmem.Used),
		Type:      "gauge",
		Timestamp: now,
		Labels:    map[string]string{},
	})

	metrics = append(metrics, models.Metric{
		Name:      "memory_available_bytes",
		Value:     float64(vmem.Available),
		Type:      "gauge",
		Timestamp: now,
		Labels:    map[string]string{},
	})

	metrics = append(metrics, models.Metric{
		Name:      "memory_usage_percent",
		Value:     vmem.UsedPercent,
		Type:      "gauge",
		Timestamp: now,
		Labels:    map[string]string{},
	})

	if m.cfg.IncludeSwap {
		swap, err := mem.SwapMemoryWithContext(ctx)
		if err == nil {
			metrics = append(metrics, models.Metric{
				Name:      "swap_total_bytes",
				Value:     float64(swap.Total),
				Type:      "gauge",
				Timestamp: now,
				Labels:    map[string]string{},
			})

			metrics = append(metrics, models.Metric{
				Name:      "swap_used_bytes",
				Value:     float64(swap.Used),
				Type:      "gauge",
				Timestamp: now,
				Labels:    map[string]string{},
			})

			metrics = append(metrics, models.Metric{
				Name:      "swap_usage_percent",
				Value:     swap.UsedPercent,
				Type:      "gauge",
				Timestamp: now,
				Labels:    map[string]string{},
			})
		}
	}

	return metrics, nil
}

func (m *MemoryCollector) Close() error {
	return nil
}
