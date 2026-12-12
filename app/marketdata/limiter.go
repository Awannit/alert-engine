// Package marketdata talks to the Twelve Data REST API: a credit limiter, a
// cache, merging of identical requests, and the few endpoints the engine needs.
package marketdata

import (
	"context"
	"sync"
	"time"
)

// Limiter spends at most limit credits per clock minute, the window Twelve
// Data counts credits in. A caller reserves a credit before each call and
// waits for the next minute when the budget is spent.
type Limiter struct {
	mu     sync.Mutex
	limit  int
	minute int64
	used   int
	now    func() time.Time
}

// NewLimiter returns a limiter allowing limit credits per minute.
func NewLimiter(limit int) *Limiter {
	return &Limiter{limit: limit, now: time.Now}
}

// Reserve takes one credit, waiting for the next minute if needed.
func (l *Limiter) Reserve(ctx context.Context) error { return l.reserve(ctx, false) }

// reserve is Reserve for any caller. A background caller may use only three
// quarters of a minute's credits, so a user never waits behind a bulk refresh.
func (l *Limiter) reserve(ctx context.Context, background bool) error {
	for {
		wait := l.try(background)
		if wait == 0 {
			return nil
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (l *Limiter) try(background bool) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	m := now.Unix() / 60
	if m != l.minute {
		l.minute, l.used = m, 0
	}
	limit := l.limit
	if background {
		limit -= l.limit / 4
	}
	if l.used < limit {
		l.used++
		return 0
	}
	return time.Unix((m+1)*60, 0).Sub(now) + 50*time.Millisecond
}

// Exhaust marks this minute's budget as spent, after the API answered 429.
func (l *Limiter) Exhaust() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.minute, l.used = l.now().Unix()/60, l.limit
}

// Used returns the credits spent in the current minute.
func (l *Limiter) Used() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.now().Unix()/60 != l.minute {
		return 0
	}
	return l.used
}
