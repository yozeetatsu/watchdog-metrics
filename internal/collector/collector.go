package collector

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
	"github.com/yozeetatsu/watchdog-metrics/internal/storage"
)

type Collector interface {
	Name() string
	Collect(ctx context.Context) ([]models.Metric, error)
	Close() error
}

type Manager struct {
	collectors []Collector
	storage    storage.Storage
	cfg        config.CollectorConfig
	stopCh     chan struct{}
	wg         sync.WaitGroup
	mu         sync.RWMutex
}

func NewManager(cfg config.CollectorConfig, store storage.Storage) *Manager {
	return &Manager{
		collectors: make([]Collector, 0),
		storage:    store,
		cfg:        cfg,
		stopCh:     make(chan struct{}),
	}
}

func (m *Manager) Start(ctx context.Context) error {
	for _, name := range m.cfg.Enabled {
		collector, err := m.createCollector(name)
		if err != nil {
			return fmt.Errorf("create collector %s: %w", name, err)
		}
		m.collectors = append(m.collectors, collector)
	}

	for _, c := range m.collectors {
		m.wg.Add(1)
		go m.runCollector(ctx, c)
	}

	return nil
}

func (m *Manager) Stop() {
	close(m.stopCh)
	m.wg.Wait()

	for _, c := range m.collectors {
		c.Close()
	}
}

func (m *Manager) GetCollectors() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, len(m.collectors))
	for i, c := range m.collectors {
		names[i] = c.Name()
	}
	return names
}

func (m *Manager) createCollector(name string) (Collector, error) {
	switch name {
	case "cpu":
		return NewCPUCollector(m.cfg.CPU), nil
	case "memory":
		return NewMemoryCollector(m.cfg.Memory), nil
	case "disk":
		return NewDiskCollector(m.cfg.Disk), nil
	case "network":
		return NewNetworkCollector(m.cfg.Network), nil
	case "process":
		return NewProcessCollector(m.cfg.Process), nil
	default:
		return nil, fmt.Errorf("unknown collector: %s", name)
	}
}

func (m *Manager) runCollector(ctx context.Context, c Collector) {
	defer m.wg.Done()

	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.collect(ctx, c)
		case <-m.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (m *Manager) collect(ctx context.Context, c Collector) {
	collectCtx, cancel := context.WithTimeout(ctx, m.cfg.Timeout)
	defer cancel()

	metrics, err := c.Collect(collectCtx)
	if err != nil {
		fmt.Printf("collector %s error: %v\n", c.Name(), err)
		return
	}

	if len(metrics) > 0 {
		if err := m.storage.WriteMetrics(ctx, metrics); err != nil {
			fmt.Printf("write metrics from %s: %v\n", c.Name(), err)
		}
	}
}
