package generator

import (
	"sync"
	"time"
)

// rebuildLimiter spaces out NetworkRoot rebuilds.
//
// Every rebuild rewrites the last page of the NetworkRoot under a new CID and
// leaves the previous one in IPFS unreferenced, so rebuilding after each of the
// hundreds of epochs finalized in a day would grow the repo for no benefit: the
// root only has to be current, not current to the second.
//
// The first request after a quiet period runs at once. Requests inside the
// interval collapse into a single run scheduled for the end of the interval, so
// the root is always rebuilt at most minInterval after the last finalize.
type rebuildLimiter struct {
	minInterval time.Duration
	now         func() time.Time
	afterFunc   func(d time.Duration, f func())

	mu      sync.Mutex
	last    time.Time
	pending bool
}

func newRebuildLimiter(minInterval time.Duration) *rebuildLimiter {
	return &rebuildLimiter{
		minInterval: minInterval,
		now:         time.Now,
		afterFunc:   func(d time.Duration, f func()) { time.AfterFunc(d, f) },
	}
}

// Request runs fn now or schedules it, and reports whether it ran now.
// fn runs outside the lock, never concurrently with a scheduled run that was
// started earlier unless fn itself takes longer than minInterval.
func (l *rebuildLimiter) Request(fn func()) bool {
	l.mu.Lock()
	now := l.now()
	if l.minInterval <= 0 || (!l.pending && now.Sub(l.last) >= l.minInterval) {
		l.last = now
		l.mu.Unlock()
		fn()
		return true
	}
	if l.pending {
		l.mu.Unlock()
		return false
	}
	l.pending = true
	wait := l.last.Add(l.minInterval).Sub(now)
	l.mu.Unlock()

	l.afterFunc(wait, func() {
		l.mu.Lock()
		l.pending = false
		l.last = l.now()
		l.mu.Unlock()
		fn()
	})
	return false
}
