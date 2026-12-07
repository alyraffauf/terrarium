package palustre

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	defaultWriteSoftLimit = 25 * time.Millisecond
	defaultWriteHardLimit = 100 * time.Millisecond
	defaultMaxBackfillLag = 2 * time.Second
)

// WritePacer tracks SQLite transaction latency and yields low-priority
// background backfill workers when commits slow down.
type WritePacer struct {
	ewmaNs atomic.Int64
	yields atomic.Uint64
}

// Observe updates the exponentially weighted moving average (alpha = 1/8) of
// SQLite write transaction durations.
func (p *WritePacer) Observe(duration time.Duration) {
	if p == nil || duration < 0 {
		return
	}
	sample := duration.Nanoseconds()
	for {
		prev := p.ewmaNs.Load()
		next := sample
		if prev > 0 {
			next = (prev*7 + sample) / 8
		}
		if p.ewmaNs.CompareAndSwap(prev, next) {
			return
		}
	}
}

// Latency returns the current smoothed write transaction duration.
func (p *WritePacer) Latency() time.Duration {
	if p == nil {
		return 0
	}
	return time.Duration(p.ewmaNs.Load())
}

// Yields returns how many times background workers paused due to write latency.
func (p *WritePacer) Yields() uint64 {
	if p == nil {
		return 0
	}
	return p.yields.Load()
}

// BackfillDelay computes how long a low-priority background worker should yield
// before starting its next unit of work.
func (p *WritePacer) BackfillDelay() time.Duration {
	if p == nil {
		return 0
	}
	return BackfillYieldDuration(p.Latency())
}

// BackfillYieldDuration maps smoothed SQLite commit latency to a backfill pause.
func BackfillYieldDuration(latency time.Duration) time.Duration {
	if latency < defaultWriteSoftLimit {
		return 0
	}
	if latency < defaultWriteHardLimit {
		return latency * 2
	}
	return min(defaultMaxBackfillLag, latency*4)
}

// YieldBackfill pauses a background worker when recent SQLite commits are slow.
// Returns false if ctx is cancelled while yielding.
func (p *WritePacer) YieldBackfill(ctx context.Context) bool {
	delay := p.BackfillDelay()
	if delay <= 0 {
		return ctx.Err() == nil
	}
	p.yields.Add(1)
	return Pause(ctx, delay)
}
