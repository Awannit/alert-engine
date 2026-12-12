// Package metrics keeps simple in-process counters and latency samples for
// the /metrics endpoint.
package metrics

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Latency keeps the most recent samples in a fixed ring, so memory stays
// bounded however long the engine runs.
type Latency struct {
	mu      sync.Mutex
	samples []time.Duration
	next    int
	full    bool
	count   atomic.Int64
	max     atomic.Int64
}

// NewLatency returns a recorder that keeps the last n samples.
func NewLatency(n int) *Latency { return &Latency{samples: make([]time.Duration, n)} }

// Observe records one duration.
func (l *Latency) Observe(d time.Duration) {
	l.count.Add(1)
	for {
		old := l.max.Load()
		if int64(d) <= old || l.max.CompareAndSwap(old, int64(d)) {
			break
		}
	}
	l.mu.Lock()
	l.samples[l.next] = d
	l.next++
	if l.next == len(l.samples) {
		l.next, l.full = 0, true
	}
	l.mu.Unlock()
}

// Summary is what /metrics shows for one latency recorder, in milliseconds.
type Summary struct {
	Count int64   `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

// Summary computes percentiles over the samples currently kept.
func (l *Latency) Summary() Summary {
	l.mu.Lock()
	n := l.next
	if l.full {
		n = len(l.samples)
	}
	s := slices.Clone(l.samples[:n])
	l.mu.Unlock()
	out := Summary{Count: l.count.Load(), Max: ms(time.Duration(l.max.Load()))}
	if len(s) == 0 {
		return out
	}
	slices.Sort(s)
	pick := func(p float64) float64 { return ms(s[min(len(s)-1, int(p*float64(len(s))))]) }
	out.P50, out.P95, out.P99 = pick(0.50), pick(0.95), pick(0.99)
	return out
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
