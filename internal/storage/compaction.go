package storage

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v3"
)

type Compactor struct {
	db         *badger.DB
	interval   time.Duration
	stopCh     chan struct{}
	wg         sync.WaitGroup
	mu         sync.Mutex
	lastRun    time.Time
	stats      CompactionStats
}

type CompactionStats struct {
	TotalRuns       int64
	LastRunDuration time.Duration
	BytesCompacted  int64
	KeysCompacted   int64
	Errors          int64
}

func NewCompactor(db *badger.DB, interval time.Duration) *Compactor {
	return &Compactor{
		db:       db,
		interval: interval,
		stopCh:   make(chan struct{}),
	}
}

func (c *Compactor) Start() {
	c.wg.Add(1)
	go c.compactionLoop()
}

func (c *Compactor) Stop() {
	close(c.stopCh)
	c.wg.Wait()
}

func (c *Compactor) compactionLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.runCompaction()
		case <-c.stopCh:
			return
		}
	}
}

func (c *Compactor) runCompaction() {
	c.mu.Lock()
	defer c.mu.Unlock()

	start := time.Now()
	c.lastRun = start

	err := c.db.RunValueLogGC(0.5)
	if err != nil && err != badger.ErrNoRewrite {
		c.stats.Errors++
		fmt.Printf("compaction error: %v\n", err)
		return
	}

	c.stats.TotalRuns++
	c.stats.LastRunDuration = time.Since(start)
}

func (c *Compactor) GetStats() CompactionStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

func (c *Compactor) ForceCompaction() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.db.Flatten(4)
}

type RetentionManager struct {
	storage      *timeSeriesStorage
	retentionDays int
	interval     time.Duration
	stopCh       chan struct{}
	wg           sync.WaitGroup
	mu           sync.Mutex
	stats        RetentionStats
}

type RetentionStats struct {
	TotalRuns       int64
	LastRunDuration time.Duration
	KeysDeleted     int64
	BytesFreed      int64
	Errors          int64
}

func NewRetentionManager(storage *timeSeriesStorage, retentionDays int, interval time.Duration) *RetentionManager {
	return &RetentionManager{
		storage:       storage,
		retentionDays: retentionDays,
		interval:      interval,
		stopCh:        make(chan struct{}),
	}
}

func (r *RetentionManager) Start() {
	r.wg.Add(1)
	go r.retentionLoop()
}

func (r *RetentionManager) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}

func (r *RetentionManager) retentionLoop() {
	defer r.wg.Done()

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			r.runRetention()
		case <-r.stopCh:
			return
		}
	}
}

func (r *RetentionManager) runRetention() {
	r.mu.Lock()
	defer r.mu.Unlock()

	start := time.Now()
	cutoff := time.Now().Add(-time.Duration(r.retentionDays) * 24 * time.Hour).Unix()

	keysDeleted := int64(0)

	err := r.storage.db.Update(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.Key()

			_, _, ts, err := r.storage.parseKey(key)
			if err != nil {
				continue
			}

			if ts < cutoff {
				if err := txn.Delete(key); err != nil {
					return err
				}
				keysDeleted++
			}
		}
		return nil
	})

	if err != nil {
		r.stats.Errors++
		fmt.Printf("retention error: %v\n", err)
		return
	}

	r.stats.TotalRuns++
	r.stats.LastRunDuration = time.Since(start)
	r.stats.KeysDeleted += keysDeleted
}

func (r *RetentionManager) GetStats() RetentionStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

func (r *RetentionManager) ForceRetention(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	cutoff := time.Now().Add(-time.Duration(r.retentionDays) * 24 * time.Hour).Unix()

	return r.storage.db.Update(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			item := it.Item()
			key := item.Key()

			_, _, ts, err := r.storage.parseKey(key)
			if err != nil {
				continue
			}

			if ts < cutoff {
				if err := txn.Delete(key); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
