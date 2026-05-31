package storage

import (
	"context"
	"fmt"

	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type prometheusStorage struct {
	cfg config.StorageConfig
}

func newPrometheusStorage(cfg config.StorageConfig) (*prometheusStorage, error) {
	return &prometheusStorage{
		cfg: cfg,
	}, nil
}

func (p *prometheusStorage) WriteMetrics(ctx context.Context, metrics []models.Metric) error {
	return fmt.Errorf("prometheus storage write not implemented")
}

func (p *prometheusStorage) QueryMetrics(ctx context.Context, query models.Query) ([]models.MetricSeries, error) {
	return nil, fmt.Errorf("prometheus storage query not implemented")
}

func (p *prometheusStorage) WriteAlertState(ctx context.Context, state models.AlertState) error {
	return fmt.Errorf("prometheus storage alert write not implemented")
}

func (p *prometheusStorage) GetAlertStates(ctx context.Context, filters map[string]string) ([]models.AlertState, error) {
	return nil, fmt.Errorf("prometheus storage alert query not implemented")
}

func (p *prometheusStorage) GetMetricNames(ctx context.Context) ([]string, error) {
	return nil, fmt.Errorf("prometheus storage metric names not implemented")
}

func (p *prometheusStorage) GetLabelValues(ctx context.Context, labelName string) ([]string, error) {
	return nil, fmt.Errorf("prometheus storage label values not implemented")
}

func (p *prometheusStorage) Close() error {
	return nil
}

type influxDBStorage struct {
	cfg config.StorageConfig
}

func newInfluxDBStorage(cfg config.StorageConfig) (*influxDBStorage, error) {
	return &influxDBStorage{
		cfg: cfg,
	}, nil
}

func (i *influxDBStorage) WriteMetrics(ctx context.Context, metrics []models.Metric) error {
	return fmt.Errorf("influxdb storage write not implemented")
}

func (i *influxDBStorage) QueryMetrics(ctx context.Context, query models.Query) ([]models.MetricSeries, error) {
	return nil, fmt.Errorf("influxdb storage query not implemented")
}

func (i *influxDBStorage) WriteAlertState(ctx context.Context, state models.AlertState) error {
	return fmt.Errorf("influxdb storage alert write not implemented")
}

func (i *influxDBStorage) GetAlertStates(ctx context.Context, filters map[string]string) ([]models.AlertState, error) {
	return nil, fmt.Errorf("influxdb storage alert query not implemented")
}

func (i *influxDBStorage) GetMetricNames(ctx context.Context) ([]string, error) {
	return nil, fmt.Errorf("influxdb storage metric names not implemented")
}

func (i *influxDBStorage) GetLabelValues(ctx context.Context, labelName string) ([]string, error) {
	return nil, fmt.Errorf("influxdb storage label values not implemented")
}

func (i *influxDBStorage) Close() error {
	return nil
}
