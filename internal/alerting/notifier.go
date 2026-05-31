package alerting

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type Notifier struct {
	channels      []NotificationChannel
	queue         chan models.AlertState
	workers       int
	stopCh        chan struct{}
	wg            sync.WaitGroup
	mu            sync.RWMutex
	stats         NotifierStats
	rateLimiter   *AlertRateLimiter
}

type NotifierStats struct {
	TotalSent     int64
	TotalFailed   int64
	TotalQueued   int64
	QueueSize     int
	LastSentTime  time.Time
}

func NewNotifier(channels []NotificationChannel, workers int) *Notifier {
	return &Notifier{
		channels:    channels,
		queue:       make(chan models.AlertState, 1000),
		workers:     workers,
		stopCh:      make(chan struct{}),
		rateLimiter: NewAlertRateLimiter(100, time.Minute),
	}
}

func (n *Notifier) Start() {
	for i := 0; i < n.workers; i++ {
		n.wg.Add(1)
		go n.worker()
	}
}

func (n *Notifier) Stop() {
	close(n.stopCh)
	n.wg.Wait()
}

func (n *Notifier) Notify(ctx context.Context, alert models.AlertState) error {
	if !n.rateLimiter.Allow(alert.RuleName) {
		return fmt.Errorf("rate limit exceeded for rule %s", alert.RuleName)
	}

	select {
	case n.queue <- alert:
		n.mu.Lock()
		n.stats.TotalQueued++
		n.stats.QueueSize = len(n.queue)
		n.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return fmt.Errorf("notification queue full")
	}
}

func (n *Notifier) worker() {
	defer n.wg.Done()

	for {
		select {
		case alert := <-n.queue:
			n.sendAlert(context.Background(), alert)
		case <-n.stopCh:
			return
		}
	}
}

func (n *Notifier) sendAlert(ctx context.Context, alert models.AlertState) {
	n.mu.RLock()
	channels := n.channels
	n.mu.RUnlock()

	success := false
	for _, ch := range channels {
		if err := ch.Send(ctx, alert); err != nil {
			fmt.Printf("send alert via channel: %v\n", err)
		} else {
			success = true
		}
	}

	n.mu.Lock()
	if success {
		n.stats.TotalSent++
		n.stats.LastSentTime = time.Now()
	} else {
		n.stats.TotalFailed++
	}
	n.stats.QueueSize = len(n.queue)
	n.mu.Unlock()
}

func (n *Notifier) GetStats() NotifierStats {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.stats
}

type AlertRateLimiter struct {
	limits   map[string]*rateLimitEntry
	mu       sync.RWMutex
	maxRate  int
	window   time.Duration
}

type rateLimitEntry struct {
	count     int
	resetTime time.Time
}

func NewAlertRateLimiter(maxRate int, window time.Duration) *AlertRateLimiter {
	return &AlertRateLimiter{
		limits:  make(map[string]*rateLimitEntry),
		maxRate: maxRate,
		window:  window,
	}
}

func (a *AlertRateLimiter) Allow(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	now := time.Now()
	entry, exists := a.limits[key]

	if !exists || now.After(entry.resetTime) {
		a.limits[key] = &rateLimitEntry{
			count:     1,
			resetTime: now.Add(a.window),
		}
		return true
	}

	if entry.count >= a.maxRate {
		return false
	}

	entry.count++
	return true
}

func (a *AlertRateLimiter) Reset(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.limits, key)
}
