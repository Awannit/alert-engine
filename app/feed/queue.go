// Package feed brings live prices from the Twelve Data WebSocket to the
// engine: a supervisor that keeps one connection alive, a subscription
// manager, and per-symbol queues drained by a pool of workers.
package feed

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/Awannit/alert-engine/app/engine"
)

const queueLimit = 256 // ticks waiting per symbol

// queue holds the ticks of one symbol that wait for a worker. A symbol is
// handed to at most one worker at a time, so its ticks stay in order, while
// different symbols are processed in parallel.
type queue struct {
	sym       string
	mu        sync.Mutex
	ticks     []engine.Tick
	scheduled bool
	gap       bool // ticks may have been missed: mark the next one
	// Non-zero while the symbol's history loads: ticks are kept, not yet
	// processed, at the latest until this time.
	heldUntil time.Time
}

// dispatcher routes ticks to per-symbol queues without ever blocking the
// WebSocket reader.
type dispatcher struct {
	mu     sync.Mutex
	queues map[string]*queue
	ready  chan *queue
	quit   chan struct{}
	wg     sync.WaitGroup
	eng    *engine.Engine

	Dropped atomic.Int64 // ticks dropped because a symbol's queue was full
}

func newDispatcher(eng *engine.Engine, workers int) *dispatcher {
	d := &dispatcher{queues: map[string]*queue{}, ready: make(chan *queue, 1<<16),
		quit: make(chan struct{}), eng: eng}
	for range workers {
		d.wg.Add(1)
		go d.work()
	}
	return d
}

// stop ends the workers after their current batch.
func (d *dispatcher) stop() {
	close(d.quit)
	d.wg.Wait()
}

func (d *dispatcher) queue(sym string) *queue {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[sym]
	if !ok {
		q = &queue{sym: sym}
		d.queues[sym] = q
	}
	return q
}

// push adds a tick. A full queue drops the tick and marks a gap, so the
// next tick does not complete a crossing across the missing ones.
func (d *dispatcher) push(t engine.Tick) {
	q := d.queue(t.Symbol)
	q.mu.Lock()
	if len(q.ticks) >= queueLimit {
		q.gap = true
		q.mu.Unlock()
		d.Dropped.Add(1)
		return
	}
	if q.gap {
		t.Gap, q.gap = true, false
	}
	q.ticks = append(q.ticks, t)
	schedule := !q.scheduled && q.heldUntil.IsZero()
	q.scheduled = q.scheduled || schedule
	q.mu.Unlock()
	if schedule {
		d.ready <- q // never blocks: each queue is in ready at most once
	}
}

// hold keeps a symbol's ticks waiting until release is called.
func (d *dispatcher) hold(sym string, until time.Time) {
	q := d.queue(sym)
	q.mu.Lock()
	q.heldUntil = until
	q.mu.Unlock()
}

// release lets a held symbol's ticks be processed, in the order they came.
func (d *dispatcher) release(sym string) {
	q := d.queue(sym)
	q.mu.Lock()
	schedule := !q.heldUntil.IsZero() && !q.scheduled && len(q.ticks) > 0
	q.heldUntil = time.Time{}
	q.scheduled = q.scheduled || schedule
	q.mu.Unlock()
	if schedule {
		d.ready <- q
	}
}

// held returns the symbols being held, with their deadlines.
func (d *dispatcher) held() map[string]time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := map[string]time.Time{}
	for sym, q := range d.queues {
		q.mu.Lock()
		if !q.heldUntil.IsZero() {
			out[sym] = q.heldUntil
		}
		q.mu.Unlock()
	}
	return out
}

// markGap flags the next tick of each symbol (or of all symbols when none
// are given) as following a gap.
func (d *dispatcher) markGap(syms ...string) {
	if len(syms) == 0 {
		d.mu.Lock()
		for s := range d.queues {
			syms = append(syms, s)
		}
		d.mu.Unlock()
	}
	for _, s := range syms {
		q := d.queue(s)
		q.mu.Lock()
		// A held symbol with no tick yet has nothing to be discontinuous
		// with, and a gap would throw away the history being loaded for it.
		q.gap = q.gap || q.heldUntil.IsZero() || len(q.ticks) > 0
		q.mu.Unlock()
	}
}

// depth returns the number of ticks waiting in all queues.
func (d *dispatcher) depth() int {
	d.mu.Lock()
	qs := make([]*queue, 0, len(d.queues))
	for _, q := range d.queues {
		qs = append(qs, q)
	}
	d.mu.Unlock()
	n := 0
	for _, q := range qs {
		q.mu.Lock()
		n += len(q.ticks)
		q.mu.Unlock()
	}
	return n
}

func (d *dispatcher) work() {
	defer d.wg.Done()
	for {
		select {
		case <-d.quit:
			return
		case q := <-d.ready:
			q.mu.Lock()
			batch := q.ticks
			q.ticks = nil
			q.mu.Unlock()

			d.eng.ProcessLive(q.sym, batch)

			q.mu.Lock()
			again := len(q.ticks) > 0 && q.heldUntil.IsZero()
			q.scheduled = again
			q.mu.Unlock()
			if again {
				d.ready <- q
			}
		}
	}
}
