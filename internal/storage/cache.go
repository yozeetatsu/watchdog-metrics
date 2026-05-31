package storage

import (
	"container/list"
	"sync"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type Cache struct {
	data     map[string]*list.List
	index    map[string]*cacheEntry
	mu       sync.RWMutex
	maxSize  int
	ttl      time.Duration
	evictCh  chan string
	stopCh   chan struct{}
}

type cacheEntry struct {
	key       string
	value     interface{}
	timestamp time.Time
	element   *list.Element
}

func NewCache(maxSize int, ttl time.Duration) *Cache {
	c := &Cache{
		data:    make(map[string]*list.List),
		index:   make(map[string]*cacheEntry),
		maxSize: maxSize,
		ttl:     ttl,
		evictCh: make(chan string, 100),
		stopCh:  make(chan struct{}),
	}

	go c.evictionLoop()
	return c
}

func (c *Cache) Get(key string) (interface{}, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, exists := c.index[key]
	if !exists {
		return nil, false
	}

	if time.Since(entry.timestamp) > c.ttl {
		return nil, false
	}

	return entry.value, true
}

func (c *Cache) Set(key string, value interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, exists := c.index[key]; exists {
		entry.value = value
		entry.timestamp = time.Now()
		return
	}

	if len(c.index) >= c.maxSize {
		c.evictOldest()
	}

	entry := &cacheEntry{
		key:       key,
		value:     value,
		timestamp: time.Now(),
	}

	c.index[key] = entry
}

func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.index, key)
}

func (c *Cache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.data = make(map[string]*list.List)
	c.index = make(map[string]*cacheEntry)
}

func (c *Cache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.index)
}

func (c *Cache) evictOldest() {
	var oldestKey string
	var oldestTime time.Time

	for key, entry := range c.index {
		if oldestKey == "" || entry.timestamp.Before(oldestTime) {
			oldestKey = key
			oldestTime = entry.timestamp
		}
	}

	if oldestKey != "" {
		delete(c.index, oldestKey)
	}
}

func (c *Cache) evictionLoop() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.cleanupExpired()
		case <-c.stopCh:
			return
		}
	}
}

func (c *Cache) cleanupExpired() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	toDelete := make([]string, 0)

	for key, entry := range c.index {
		if now.Sub(entry.timestamp) > c.ttl {
			toDelete = append(toDelete, key)
		}
	}

	for _, key := range toDelete {
		delete(c.index, key)
	}
}

func (c *Cache) Close() {
	close(c.stopCh)
}

type QueryCache struct {
	cache *Cache
}

func NewQueryCache(maxSize int, ttl time.Duration) *QueryCache {
	return &QueryCache{
		cache: NewCache(maxSize, ttl),
	}
}

func (q *QueryCache) Get(query models.Query) ([]models.MetricSeries, bool) {
	key := q.cacheKey(query)
	value, exists := q.cache.Get(key)
	if !exists {
		return nil, false
	}

	series, ok := value.([]models.MetricSeries)
	return series, ok
}

func (q *QueryCache) Set(query models.Query, series []models.MetricSeries) {
	key := q.cacheKey(query)
	q.cache.Set(key, series)
}

func (q *QueryCache) cacheKey(query models.Query) string {
	return ""
}

func (q *QueryCache) Invalidate(metric string) {
	q.cache.Clear()
}

func (q *QueryCache) Close() {
	q.cache.Close()
}

type MetricCache struct {
	cache *Cache
}

func NewMetricCache(maxSize int, ttl time.Duration) *MetricCache {
	return &MetricCache{
		cache: NewCache(maxSize, ttl),
	}
}

func (m *MetricCache) GetMetrics(name string) ([]models.Metric, bool) {
	value, exists := m.cache.Get(name)
	if !exists {
		return nil, false
	}

	metrics, ok := value.([]models.Metric)
	return metrics, ok
}

func (m *MetricCache) SetMetrics(name string, metrics []models.Metric) {
	m.cache.Set(name, metrics)
}

func (m *MetricCache) InvalidateMetric(name string) {
	m.cache.Delete(name)
}

func (m *MetricCache) Close() {
	m.cache.Close()
}

type AggregationCache struct {
	cache *Cache
}

func NewAggregationCache(maxSize int, ttl time.Duration) *AggregationCache {
	return &AggregationCache{
		cache: NewCache(maxSize, ttl),
	}
}

func (a *AggregationCache) Get(key string) (float64, bool) {
	value, exists := a.cache.Get(key)
	if !exists {
		return 0, false
	}

	result, ok := value.(float64)
	return result, ok
}

func (a *AggregationCache) Set(key string, value float64) {
	a.cache.Set(key, value)
}

func (a *AggregationCache) Close() {
	a.cache.Close()
}
