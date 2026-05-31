package storage

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type Storage interface {
	WriteMetrics(ctx context.Context, metrics []models.Metric) error
	QueryMetrics(ctx context.Context, query models.Query) ([]models.MetricSeries, error)
	WriteAlertState(ctx context.Context, state models.AlertState) error
	GetAlertStates(ctx context.Context, filters map[string]string) ([]models.AlertState, error)
	GetMetricNames(ctx context.Context) ([]string, error)
	GetLabelValues(ctx context.Context, labelName string) ([]string, error)
	Close() error
}

type Manager struct {
	storage Storage
	buffer  []models.Metric
	mu      sync.RWMutex
	cfg     config.StorageConfig
	flushCh chan struct{}
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func New(cfg config.StorageConfig) (Storage, error) {
	switch cfg.Type {
	case "timeseries":
		return newTimeSeriesStorage(cfg)
	case "prometheus":
		return newPrometheusStorage(cfg)
	case "influxdb":
		return newInfluxDBStorage(cfg)
	default:
		return nil, fmt.Errorf("unsupported storage type: %s", cfg.Type)
	}
}

func NewManager(cfg config.StorageConfig) (*Manager, error) {
	storage, err := New(cfg)
	if err != nil {
		return nil, err
	}

	m := &Manager{
		storage: storage,
		buffer:  make([]models.Metric, 0, cfg.MaxBatchSize),
		cfg:     cfg,
		flushCh: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
	}

	m.wg.Add(1)
	go m.flushLoop()

	return m, nil
}

func (m *Manager) WriteMetrics(ctx context.Context, metrics []models.Metric) error {
	m.mu.Lock()
	m.buffer = append(m.buffer, metrics...)
	shouldFlush := len(m.buffer) >= m.cfg.MaxBatchSize
	m.mu.Unlock()

	if shouldFlush {
		select {
		case m.flushCh <- struct{}{}:
		default:
		}
	}

	return nil
}

func (m *Manager) QueryMetrics(ctx context.Context, query models.Query) ([]models.MetricSeries, error) {
	return m.storage.QueryMetrics(ctx, query)
}

func (m *Manager) WriteAlertState(ctx context.Context, state models.AlertState) error {
	return m.storage.WriteAlertState(ctx, state)
}

func (m *Manager) GetAlertStates(ctx context.Context, filters map[string]string) ([]models.AlertState, error) {
	return m.storage.GetAlertStates(ctx, filters)
}

func (m *Manager) GetMetricNames(ctx context.Context) ([]string, error) {
	return m.storage.GetMetricNames(ctx)
}

func (m *Manager) GetLabelValues(ctx context.Context, labelName string) ([]string, error) {
	return m.storage.GetLabelValues(ctx, labelName)
}

func (m *Manager) Close() error {
	close(m.stopCh)
	m.wg.Wait()

	m.mu.Lock()
	if len(m.buffer) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := m.storage.WriteMetrics(ctx, m.buffer); err != nil {
			m.mu.Unlock()
			return fmt.Errorf("flush remaining metrics: %w", err)
		}
		m.buffer = m.buffer[:0]
	}
	m.mu.Unlock()

	return m.storage.Close()
}

func (m *Manager) flushLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.flush()
		case <-m.flushCh:
			m.flush()
		case <-m.stopCh:
			return
		}
	}
}

func (m *Manager) flush() {
	m.mu.Lock()
	if len(m.buffer) == 0 {
		m.mu.Unlock()
		return
	}

	toFlush := make([]models.Metric, len(m.buffer))
	copy(toFlush, m.buffer)
	m.buffer = m.buffer[:0]
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := m.storage.WriteMetrics(ctx, toFlush); err != nil {
		fmt.Printf("flush metrics error: %v\n", err)
	}
}
