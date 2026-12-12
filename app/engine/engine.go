// Package engine evaluates rules on ticks. Live WebSocket ticks and
// POST /eval/ticks go through the same function, apply.
package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Awannit/alert-engine/app/metrics"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/store"
)

const (
	maxInMemory   = 20000 // symbols kept in memory; idle EVAL: ones are evicted
	maxPerRequest = 5000  // distinct symbols in one POST /eval/ticks
	largeRequest  = 500   // above this, requests take turns so they cannot pin memory together
)

// Tick is one price. Times are microseconds since the Unix epoch. TS is the
// market time: the submitted timestamp for EVAL: ticks, the start of the
// market minute for live ones; it places the tick in a candle. At is when the
// tick reached the engine; a live alert is stamped with it. Gap marks the
// first tick after ticks for this symbol may have been missed.
type Tick struct {
	Symbol string
	Price  float64
	TS     int64
	At     int64
	Gap    bool
}

// Engine owns per-symbol state and turns ticks into alerts.
type Engine struct {
	db    *store.Store
	rules *rule.Index
	log   *slog.Logger

	mu   sync.Mutex
	syms map[string]*symbolState

	large sync.Mutex // one very large eval request at a time

	Ticks       atomic.Int64 // ticks applied and, if they changed anything, committed
	Failed      atomic.Int64 // live ticks lost to a database error
	Corrections atomic.Int64 // late live events that changed a closed candle
	LateIgnored atomic.Int64 // late live events with no candle to change
	AlertsFired atomic.Int64
	CommitFails atomic.Int64
	Process     *metrics.Latency // tick batch: lock to durable commit
	Detect      *metrics.Latency // live alert: tick arrival to detected_at
}

// New returns an engine.
func New(db *store.Store, rules *rule.Index, log *slog.Logger) *Engine {
	return &Engine{db: db, rules: rules, log: log, syms: map[string]*symbolState{},
		Process: metrics.NewLatency(4096), Detect: metrics.NewLatency(4096)}
}

// Symbols returns how many symbols have state in memory.
func (e *Engine) Symbols() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.syms)
}

// lock returns the symbol's state, locked and loaded.
func (e *Engine) lock(sym string) (*symbolState, error) {
	for {
		e.mu.Lock()
		st, ok := e.syms[sym]
		if !ok {
			if len(e.syms) >= maxInMemory {
				e.evictEval()
			}
			st = newSymbolState(sym)
			e.syms[sym] = st
		}
		e.mu.Unlock()
		st.mu.Lock()
		if st.dead {
			st.mu.Unlock()
			continue
		}
		if !st.loaded {
			if err := st.load(context.Background(), e.db.Read()); err != nil {
				e.discard(st)
				st.mu.Unlock()
				return nil, fmt.Errorf("load %s: %w", sym, err)
			}
		}
		return st, nil
	}
}

// discard drops in-memory state that may differ from the database, so the
// next user reloads the committed state. Call with st.mu held.
func (e *Engine) discard(st *symbolState) {
	st.dead = true
	e.mu.Lock()
	if e.syms[st.sym] == st {
		delete(e.syms, st.sym)
	}
	e.mu.Unlock()
}

// Forget drops a live symbol's market data, after it is unsubscribed.
func (e *Engine) Forget(sym string) {
	e.mu.Lock()
	st := e.syms[sym]
	e.mu.Unlock()
	if st == nil {
		return
	}
	st.mu.Lock()
	e.discard(st)
	st.mu.Unlock()
}

// evictEval drops idle EVAL: symbols from memory; their state is saved in
// the database and reloaded on the next tick. Call with e.mu held. Busy
// symbols are skipped, so this never blocks.
func (e *Engine) evictEval() {
	for sym, st := range e.syms {
		if len(e.syms) <= maxInMemory*9/10 {
			return
		}
		if st.eval && st.mu.TryLock() {
			st.dead = true
			delete(e.syms, sym)
			st.mu.Unlock()
		}
	}
}

// batch collects the writes produced by a group of ticks.
type batch struct {
	alerts  []alertRec
	pairs   map[pairKey]*pair
	candles []candleRec
	evalSym map[string]*symbolState
	ticks   int   // ticks applied, counted once they are committed
	now     int64 // detected_at of the alerts, set by write
}

type alertRec struct {
	ruleID int64
	symbol string
	fireNo int
	times  store.Times
	values string
}

type pairKey struct {
	ruleID int64
	symbol string
}

type candleRec struct {
	symbol, interval string
	start            int64
	close            float64
}

func newBatch() *batch {
	return &batch{pairs: map[pairKey]*pair{}, evalSym: map[string]*symbolState{}}
}

func (b *batch) empty() bool {
	return len(b.alerts) == 0 && len(b.pairs) == 0 && len(b.candles) == 0 && len(b.evalSym) == 0
}

// write saves the batch in one transaction: alerts, the pair states that
// produced them and EVAL: symbol state commit together or not at all.
func (b *batch) write(tx *store.Tx) error {
	b.now = tx.Now
	for _, a := range b.alerts {
		if _, err := tx.InsertAlert(a.ruleID, a.symbol, a.fireNo, a.times, a.values); err != nil {
			return err
		}
	}
	for k, p := range b.pairs {
		if err := tx.UpsertPair(k.ruleID, k.symbol, p.state, p.fires); err != nil {
			return err
		}
	}
	for _, c := range b.candles {
		if err := tx.InsertCandle(c.symbol, c.interval, c.start, c.close); err != nil {
			return err
		}
	}
	for _, st := range b.evalSym {
		if err := tx.UpsertEvalSymbol(st.sym, st.lastTS, st.price, st.prevValid, st.openJSON()); err != nil {
			return err
		}
	}
	return nil
}

// apply processes one tick: candles, then every rule of the symbol. It only
// changes memory and records writes in b; the caller commits b.
func (e *Engine) apply(st *symbolState, t Tick, rules []*rule.Rule, b *batch) {
	if t.Gap {
		st.gap()
	}
	times := store.Times{Triggered: t.TS, Source: t.TS, Received: t.At}
	if !st.eval && t.At != 0 {
		times.Triggered = t.At // the feed only names the minute
	}
	for _, s := range st.series {
		if start, c, closed := s.add(t.TS, t.Price); closed && st.eval {
			b.candles = append(b.candles, candleRec{st.sym, s.interval, start, c})
		}
	}
	x := &tickSource{st: st, prevOK: st.prevValid && st.hasTick, prevPrice: st.price}
	st.hasTick, st.lastTS, st.price = true, t.TS, t.Price
	for _, r := range rules {
		res := rule.Evaluate(r.Cond, x)
		if res == rule.Unknown {
			continue // unknown never changes state
		}
		p := st.pair(r.ID)
		switch {
		case res == rule.True && p.state != pairTrue:
			p.state = pairTrue
			p.fires++
			b.alerts = append(b.alerts, alertRec{r.ID, st.sym, p.fires, times, rule.ValuesJSON(r.Cond, x)})
		case res == rule.False && p.state != pairFalse:
			p.state = pairFalse
		default:
			continue
		}
		b.pairs[pairKey{r.ID, st.sym}] = &pair{state: p.state, fires: p.fires}
	}
	st.prevValid = true
	if st.eval {
		b.evalSym[st.sym] = st
	}
	b.ticks++
}

// correct handles a live event of an earlier market minute. It is not a new
// price: it only fixes the close of the candle of its minute, and the next
// ordinary tick is judged against the corrected indicators.
func (e *Engine) correct(st *symbolState, t Tick) {
	if t.Gap {
		st.gap()
	}
	changed := false
	for _, s := range st.series {
		if s.correct(t.TS, t.Price) {
			changed = true
		}
	}
	if changed {
		e.Corrections.Add(1)
	} else {
		e.LateIgnored.Add(1)
	}
}

// ProcessLive applies live ticks of one symbol, in order, and commits them.
func (e *Engine) ProcessLive(sym string, ticks []Tick) {
	start := time.Now()
	st, err := e.lock(sym)
	if err != nil {
		e.Failed.Add(int64(len(ticks)))
		e.log.Error("live tick", "symbol", sym, "err", err)
		return
	}
	defer st.mu.Unlock()
	rules := e.rules.ForSymbol(sym)
	b := newBatch()
	for _, t := range ticks {
		if st.hasTick && t.TS/minute < st.lastTS/minute {
			e.correct(st, t)
			continue
		}
		e.apply(st, t, rules, b)
	}
	if b.empty() {
		e.Ticks.Add(int64(b.ticks))
		return
	}
	if err := e.db.Write(b.write); err != nil {
		e.CommitFails.Add(1)
		e.Failed.Add(int64(b.ticks))
		e.log.Error("commit live ticks", "symbol", sym, "err", err)
		e.discard(st)
		return
	}
	e.Ticks.Add(int64(b.ticks))
	e.AlertsFired.Add(int64(len(b.alerts)))
	for _, a := range b.alerts {
		if a.times.Received != 0 {
			e.Detect.Observe(time.Duration(b.now-a.times.Received) * time.Microsecond)
		}
	}
	e.Process.Observe(time.Since(start))
}

// TickError is a 400 for one tick of a request.
type TickError struct {
	Index int
	Msg   string
}

func (e *TickError) Error() string { return fmt.Sprintf("ticks[%d]: %s", e.Index, e.Msg) }

// ProcessEval applies a POST /eval/ticks request: all ticks or none. It
// returns only after the alerts are durably saved.
func (e *Engine) ProcessEval(ticks []Tick) error {
	if len(ticks) == 0 {
		return nil
	}
	start := time.Now()
	names := make([]string, 0, 8)
	seen := map[string]bool{}
	for _, t := range ticks {
		if !seen[t.Symbol] {
			seen[t.Symbol] = true
			names = append(names, t.Symbol)
		}
	}
	if len(names) > maxPerRequest {
		return &TickError{Index: 0, Msg: fmt.Sprintf("too many symbols in one request: %d, at most %d", len(names), maxPerRequest)}
	}
	if len(names) > largeRequest {
		e.large.Lock()
		defer e.large.Unlock()
	}
	sort.Strings(names) // a fixed lock order means overlapping requests cannot deadlock
	states := make(map[string]*symbolState, len(names))
	defer func() {
		for _, st := range states {
			st.mu.Unlock()
		}
	}()
	for _, n := range names {
		st, err := e.lock(n)
		if err != nil {
			return err
		}
		states[n] = st
	}
	last := make(map[string]int64, len(names))
	for n, st := range states {
		if st.hasTick {
			last[n] = st.lastTS
		}
	}
	for i, t := range ticks {
		if l, ok := last[t.Symbol]; ok && t.TS < l {
			return &TickError{Index: i, Msg: fmt.Sprintf("%s timestamp %s is before the previous tick %s",
				t.Symbol, fmtTS(t.TS), fmtTS(l))}
		}
		last[t.Symbol] = t.TS
	}
	rules := make(map[string][]*rule.Rule, len(names))
	for _, n := range names {
		rules[n] = e.rules.ForSymbol(n)
	}
	b := newBatch()
	for _, t := range ticks {
		t.At = start.UnixMicro()
		e.apply(states[t.Symbol], t, rules[t.Symbol], b)
	}
	if err := e.db.Write(b.write); err != nil {
		e.CommitFails.Add(1)
		for _, st := range states {
			e.discard(st)
		}
		return fmt.Errorf("commit: %w", err)
	}
	e.Ticks.Add(int64(b.ticks))
	e.AlertsFired.Add(int64(len(b.alerts)))
	e.Process.Observe(time.Since(start))
	return nil
}

func fmtTS(us int64) string {
	return time.UnixMicro(us).UTC().Format("2006-01-02T15:04:05.000000Z07:00")
}
