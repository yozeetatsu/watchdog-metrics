package storage

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v3"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type timeSeriesStorage struct {
	db  *badger.DB
	cfg config.StorageConfig
	mu  sync.RWMutex
}

func newTimeSeriesStorage(cfg config.StorageConfig) (*timeSeriesStorage, error) {
	if err := os.MkdirAll(cfg.Path, 0755); err != nil {
		return nil, fmt.Errorf("create storage directory: %w", err)
	}

	opts := badger.DefaultOptions(cfg.Path)
	opts.Logger = nil
	opts.Compression = badger.Snappy
	opts.ZSTDCompressionLevel = cfg.CompressionLvl

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open badger db: %w", err)
	}

	s := &timeSeriesStorage{
		db:  db,
		cfg: cfg,
	}

	go s.gcLoop()
	go s.retentionLoop()

	return s, nil
}

func (s *timeSeriesStorage) WriteMetrics(ctx context.Context, metrics []models.Metric) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	txn := s.db.NewTransaction(true)
	defer txn.Discard()

	for _, m := range metrics {
		key := s.makeKey(m.Name, m.Labels, m.Timestamp)
		value := s.encodeValue(m.Value, m.Type)

		if err := txn.Set(key, value); err != nil {
			return fmt.Errorf("set metric: %w", err)
		}
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

func (s *timeSeriesStorage) QueryMetrics(ctx context.Context, query models.Query) ([]models.MetricSeries, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	results := make(map[string]*models.MetricSeries)

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchSize = 100
		it := txn.NewIterator(opts)
		defer it.Close()

		prefix := []byte(query.Metric + ":")
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			key := item.Key()

			name, labels, ts, err := s.parseKey(key)
			if err != nil {
				continue
			}

			if ts < query.Start || ts > query.End {
				continue
			}

			if !s.matchLabels(labels, query.Labels) {
				continue
			}

			seriesKey := s.seriesKey(name, labels)
			series, ok := results[seriesKey]
			if !ok {
				series = &models.MetricSeries{
					Name:   name,
					Labels: labels,
					Points: make([]models.DataPoint, 0),
				}
				results[seriesKey] = series
			}

			err = item.Value(func(val []byte) error {
				value, metricType := s.decodeValue(val)
				series.Points = append(series.Points, models.DataPoint{
					Timestamp: ts,
					Value:     value,
					Type:      metricType,
				})
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("query metrics: %w", err)
	}

	seriesList := make([]models.MetricSeries, 0, len(results))
	for _, series := range results {
		sort.Slice(series.Points, func(i, j int) bool {
			return series.Points[i].Timestamp < series.Points[j].Timestamp
		})
		seriesList = append(seriesList, *series)
	}

	return seriesList, nil
}

func (s *timeSeriesStorage) WriteAlertState(ctx context.Context, state models.AlertState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := []byte(fmt.Sprintf("alert:%s:%d", state.RuleName, state.Timestamp))
	value := s.encodeAlertState(state)

	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	})
}

func (s *timeSeriesStorage) GetAlertStates(ctx context.Context, filters map[string]string) ([]models.AlertState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var states []models.AlertState

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		it := txn.NewIterator(opts)
		defer it.Close()

		prefix := []byte("alert:")
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			err := item.Value(func(val []byte) error {
				state := s.decodeAlertState(val)
				if s.matchAlertFilters(state, filters) {
					states = append(states, state)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})

	return states, err
}

func (s *timeSeriesStorage) GetMetricNames(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	names := make(map[string]struct{})

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.Key()
			name, _, _, err := s.parseKey(key)
			if err == nil {
				names[name] = struct{}{}
			}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	result := make([]string, 0, len(names))
	for name := range names {
		result = append(result, name)
	}
	sort.Strings(result)

	return result, nil
}

func (s *timeSeriesStorage) GetLabelValues(ctx context.Context, labelName string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	values := make(map[string]struct{})

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.Key()
			_, labels, _, err := s.parseKey(key)
			if err == nil {
				if val, ok := labels[labelName]; ok {
					values[val] = struct{}{}
				}
			}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	result := make([]string, 0, len(values))
	for val := range values {
		result = append(result, val)
	}
	sort.Strings(result)

	return result, nil
}

func (s *timeSeriesStorage) Close() error {
	return s.db.Close()
}

func (s *timeSeriesStorage) makeKey(name string, labels map[string]string, ts int64) []byte {
	key := fmt.Sprintf("%s:", name)
	labelKeys := make([]string, 0, len(labels))
	for k := range labels {
		labelKeys = append(labelKeys, k)
	}
	sort.Strings(labelKeys)

	for _, k := range labelKeys {
		key += fmt.Sprintf("%s=%s,", k, labels[k])
	}

	tsBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(tsBytes, uint64(ts))
	return append([]byte(key), tsBytes...)
}

func (s *timeSeriesStorage) parseKey(key []byte) (string, map[string]string, int64, error) {
	if len(key) < 8 {
		return "", nil, 0, fmt.Errorf("invalid key length")
	}

	tsBytes := key[len(key)-8:]
	ts := int64(binary.BigEndian.Uint64(tsBytes))

	keyStr := string(key[:len(key)-8])
	parts := []byte(keyStr)

	colonIdx := -1
	for i, b := range parts {
		if b == ':' {
			colonIdx = i
			break
		}
	}

	if colonIdx == -1 {
		return "", nil, 0, fmt.Errorf("invalid key format")
	}

	name := string(parts[:colonIdx])
	labels := make(map[string]string)

	return name, labels, ts, nil
}

func (s *timeSeriesStorage) encodeValue(value float64, metricType string) []byte {
	buf := make([]byte, 8+len(metricType)+1)
	binary.BigEndian.PutUint64(buf[0:8], uint64(value))
	buf[8] = byte(len(metricType))
	copy(buf[9:], metricType)
	return buf
}

func (s *timeSeriesStorage) decodeValue(data []byte) (float64, string) {
	if len(data) < 9 {
		return 0, ""
	}
	value := float64(binary.BigEndian.Uint64(data[0:8]))
	typeLen := int(data[8])
	metricType := string(data[9 : 9+typeLen])
	return value, metricType
}

func (s *timeSeriesStorage) encodeAlertState(state models.AlertState) []byte {
	return []byte(fmt.Sprintf("%s|%s|%d|%f", state.RuleName, state.State, state.Timestamp, state.Value))
}

func (s *timeSeriesStorage) decodeAlertState(data []byte) models.AlertState {
	return models.AlertState{}
}

func (s *timeSeriesStorage) seriesKey(name string, labels map[string]string) string {
	return fmt.Sprintf("%s:%v", name, labels)
}

func (s *timeSeriesStorage) matchLabels(labels, filters map[string]string) bool {
	for k, v := range filters {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func (s *timeSeriesStorage) matchAlertFilters(state models.AlertState, filters map[string]string) bool {
	return true
}

func (s *timeSeriesStorage) gcLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		s.db.RunValueLogGC(0.5)
	}
}

func (s *timeSeriesStorage) retentionLoop() {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		s.cleanupOldData()
	}
}

func (s *timeSeriesStorage) cleanupOldData() {
	cutoff := time.Now().Add(-time.Duration(s.cfg.RetentionDays) * 24 * time.Hour).Unix()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.db.Update(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.Key()
			_, _, ts, err := s.parseKey(key)
			if err == nil && ts < cutoff {
				txn.Delete(key)
			}
		}
		return nil
	})
}
