package cache

import (
	"time"

	"httpcached/internal/infra/logger"

	"go.uber.org/zap"
)

// caretaker periodically enforces the hard retention cap and the size budget. It
// runs out-of-band so request handling never blocks on eviction.
type caretaker struct {
	store    *Store
	stats    *Stats
	interval time.Duration
	stop     chan struct{}
}

func newCaretaker(store *Store, stats *Stats, interval time.Duration) *caretaker {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	return &caretaker{store: store, stats: stats, interval: interval, stop: make(chan struct{})}
}

func (j *caretaker) start() {
	go func() {
		t := time.NewTicker(j.interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				j.sweep()
			case <-j.stop:
				return
			}
		}
	}()
}

func (j *caretaker) sweep() {
	expired := j.store.sweepExpired(time.Now())
	evicted := j.store.evictToSize()
	if expired > 0 {
		j.stats.addExpired(int64(expired))
	}
	if evicted > 0 {
		j.stats.addEvictions(int64(evicted))
	}
	if expired > 0 || evicted > 0 {
		logger.Info("cache caretaker swept",
			zap.Int("expired", expired),
			zap.Int("evicted", evicted),
			zap.Int64("disk_bytes", j.store.size()),
		)
	}
}

func (j *caretaker) close() { close(j.stop) }
