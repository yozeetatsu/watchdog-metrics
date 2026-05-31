package collector

import (
	"context"
	"fmt"
	"time"

	"github.com/shirou/gopsutil/v3/net"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type NetworkCollector struct {
	cfg config.NetworkConfig
}

func NewNetworkCollector(cfg config.NetworkConfig) *NetworkCollector {
	return &NetworkCollector{
		cfg: cfg,
	}
}

func (n *NetworkCollector) Name() string {
	return "network"
}

func (n *NetworkCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	ioCounters, err := net.IOCountersWithContext(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("get network io counters: %w", err)
	}

	for _, counter := range ioCounters {
		if len(n.cfg.Interfaces) > 0 && !n.contains(n.cfg.Interfaces, counter.Name) {
			continue
		}

		labels := map[string]string{
			"interface": counter.Name,
		}

		metrics = append(metrics, models.Metric{
			Name:      "network_bytes_sent_total",
			Value:     float64(counter.BytesSent),
			Type:      "counter",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "network_bytes_recv_total",
			Value:     float64(counter.BytesRecv),
			Type:      "counter",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "network_packets_sent_total",
			Value:     float64(counter.PacketsSent),
			Type:      "counter",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "network_packets_recv_total",
			Value:     float64(counter.PacketsRecv),
			Type:      "counter",
			Timestamp: now,
			Labels:    labels,
		})

		if n.cfg.CollectErrors {
			metrics = append(metrics, models.Metric{
				Name:      "network_errors_in_total",
				Value:     float64(counter.Errin),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})

			metrics = append(metrics, models.Metric{
				Name:      "network_errors_out_total",
				Value:     float64(counter.Errout),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})

			metrics = append(metrics, models.Metric{
				Name:      "network_drop_in_total",
				Value:     float64(counter.Dropin),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})

			metrics = append(metrics, models.Metric{
				Name:      "network_drop_out_total",
				Value:     float64(counter.Dropout),
				Type:      "counter",
				Timestamp: now,
				Labels:    labels,
			})
		}
	}

	connections, err := net.ConnectionsWithContext(ctx, "all")
	if err == nil {
		stateCount := make(map[string]int)
		for _, conn := range connections {
			stateCount[conn.Status]++
		}

		for state, count := range stateCount {
			metrics = append(metrics, models.Metric{
				Name:      "network_connections",
				Value:     float64(count),
				Type:      "gauge",
				Timestamp: now,
				Labels: map[string]string{
					"state": state,
				},
			})
		}
	}

	return metrics, nil
}

func (n *NetworkCollector) Close() error {
	return nil
}

func (n *NetworkCollector) contains(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}
