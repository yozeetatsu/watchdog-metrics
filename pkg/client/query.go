package client

import (
	"context"
	"fmt"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type QueryOptions struct {
	Metric string
	Start  int64
	End    int64
	Time   int64
	Step   int64
	Labels map[string]string
}

type QueryOption func(*QueryOptions)

func WithLabels(labels map[string]string) QueryOption {
	return func(q *QueryOptions) {
		q.Labels = labels
	}
}

func WithTime(t time.Time) QueryOption {
	return func(q *QueryOptions) {
		q.Time = t.Unix()
	}
}

func WithTimeRange(start, end time.Time) QueryOption {
	return func(q *QueryOptions) {
		q.Start = start.Unix()
		q.End = end.Unix()
	}
}

func WithStep(step int64) QueryOption {
	return func(q *QueryOptions) {
		q.Step = step
	}
}

type QueryBuilder struct {
	client  *Client
	metric  string
	labels  map[string]string
	start   int64
	end     int64
	step    int64
}

func (c *Client) NewQueryBuilder(metric string) *QueryBuilder {
	return &QueryBuilder{
		client: c,
		metric: metric,
		labels: make(map[string]string),
		step:   15,
	}
}

func (q *QueryBuilder) WithLabel(key, value string) *QueryBuilder {
	q.labels[key] = value
	return q
}

func (q *QueryBuilder) WithLabels(labels map[string]string) *QueryBuilder {
	for k, v := range labels {
		q.labels[k] = v
	}
	return q
}

func (q *QueryBuilder) WithTimeRange(start, end time.Time) *QueryBuilder {
	q.start = start.Unix()
	q.end = end.Unix()
	return q
}

func (q *QueryBuilder) WithStep(step int64) *QueryBuilder {
	q.step = step
	return q
}

func (q *QueryBuilder) Execute(ctx context.Context) ([]models.MetricSeries, error) {
	if q.start == 0 || q.end == 0 {
		return q.client.Query(ctx, q.metric, WithLabels(q.labels))
	}
	return q.client.QueryRange(ctx, q.metric, q.start, q.end, WithLabels(q.labels), WithStep(q.step))
}

type MetricWriter struct {
	client  *Client
	buffer  []models.Metric
	maxSize int
}

func (c *Client) NewMetricWriter(maxSize int) *MetricWriter {
	return &MetricWriter{
		client:  c,
		buffer:  make([]models.Metric, 0, maxSize),
		maxSize: maxSize,
	}
}

func (m *MetricWriter) Write(metric models.Metric) error {
	m.buffer = append(m.buffer, metric)
	if len(m.buffer) >= m.maxSize {
		return m.Flush(context.Background())
	}
	return nil
}

func (m *MetricWriter) WriteMany(metrics []models.Metric) error {
	m.buffer = append(m.buffer, metrics...)
	if len(m.buffer) >= m.maxSize {
		return m.Flush(context.Background())
	}
	return nil
}

func (m *MetricWriter) Flush(ctx context.Context) error {
	if len(m.buffer) == 0 {
		return nil
	}

	if err := m.client.WriteMetrics(ctx, m.buffer); err != nil {
		return err
	}

	m.buffer = m.buffer[:0]
	return nil
}

type BatchWriter struct {
	client    *Client
	batchSize int
	interval  time.Duration
	buffer    []models.Metric
	stopCh    chan struct{}
}

func (c *Client) NewBatchWriter(batchSize int, interval time.Duration) *BatchWriter {
	bw := &BatchWriter{
		client:    c,
		batchSize: batchSize,
		interval:  interval,
		buffer:    make([]models.Metric, 0, batchSize),
		stopCh:    make(chan struct{}),
	}
	go bw.flushLoop()
	return bw
}

func (b *BatchWriter) Write(metric models.Metric) error {
	b.buffer = append(b.buffer, metric)
	if len(b.buffer) >= b.batchSize {
		return b.flush()
	}
	return nil
}

func (b *BatchWriter) flush() error {
	if len(b.buffer) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := b.client.WriteMetrics(ctx, b.buffer); err != nil {
		return err
	}

	b.buffer = b.buffer[:0]
	return nil
}

func (b *BatchWriter) flushLoop() {
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			b.flush()
		case <-b.stopCh:
			b.flush()
			return
		}
	}
}

func (b *BatchWriter) Close() error {
	close(b.stopCh)
	return b.flush()
}

type QueryResult struct {
	Series []models.MetricSeries
	Error  error
}

func (c *Client) QueryAsync(ctx context.Context, metric string, opts ...QueryOption) <-chan QueryResult {
	resultCh := make(chan QueryResult, 1)

	go func() {
		series, err := c.Query(ctx, metric, opts...)
		resultCh <- QueryResult{
			Series: series,
			Error:  err,
		}
		close(resultCh)
	}()

	return resultCh
}

func (c *Client) QueryMultiple(ctx context.Context, metrics []string, opts ...QueryOption) (map[string][]models.MetricSeries, error) {
	results := make(map[string][]models.MetricSeries)

	for _, metric := range metrics {
		series, err := c.Query(ctx, metric, opts...)
		if err != nil {
			return nil, fmt.Errorf("query %s: %w", metric, err)
		}
		results[metric] = series
	}

	return results, nil
}
