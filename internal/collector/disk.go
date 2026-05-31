package collector

import (
	"context"
	"fmt"
	"time"

	"github.com/shirou/gopsutil/v3/disk"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type DiskCollector struct {
	cfg config.DiskConfig
}

func NewDiskCollector(cfg config.DiskConfig) *DiskCollector {
	if len(cfg.Paths) == 0 {
		cfg.Paths = []string{"/"}
	}
	return &DiskCollector{
		cfg: cfg,
	}
}

func (d *DiskCollector) Name() string {
	return "disk"
}

func (d *DiskCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	for _, path := range d.cfg.Paths {
		usage, err := disk.UsageWithContext(ctx, path)
		if err != nil {
			fmt.Printf("get disk usage for %s: %v\n", path, err)
			continue
		}

		labels := map[string]string{
			"path":       path,
			"fstype":     usage.Fstype,
		}

		metrics = append(metrics, models.Metric{
			Name:      "disk_total_bytes",
			Value:     float64(usage.Total),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "disk_used_bytes",
			Value:     float64(usage.Used),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "disk_free_bytes",
			Value:     float64(usage.Free),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "disk_usage_percent",
			Value:     usage.UsedPercent,
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "disk_inodes_total",
			Value:     float64(usage.InodesTotal),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "disk_inodes_used",
			Value:     float64(usage.InodesUsed),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})
	}

	ioCounters, err := disk.IOCountersWithContext(ctx)
	if err == nil {
		for device, counter := range ioCounters {
			labels := map[string]string{
				"device": device,
			}

			metrics = append(metrics, models.Metric{
				Name:      "disk_read_bytes_total",
				Value:     float64(counter.ReadBytes),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})

			metrics = append(metrics, models.Metric{
				Name:      "disk_write_bytes_total",
				Value:     float64(counter.WriteBytes),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})

			metrics = append(metrics, models.Metric{
				Name:      "disk_read_count_total",
				Value:     float64(counter.ReadCount),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})

			metrics = append(metrics, models.Metric{
				Name:      "disk_write_count_total",
				Value:     float64(counter.WriteCount),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})
		}
	}

	return metrics, nil
}

func (d *DiskCollector) Close() error {
	return nil
}
