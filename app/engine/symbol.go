package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/store"
)

// Pair states, saved in pair_state.state.
const (
	pairNever = store.PairNever
	pairFalse = store.PairFalse
	pairTrue  = store.PairTrue
)

const (
	keepLive = 5000 // closed candles kept per live series
	keepEval = 2000 // closed candles kept per EVAL: series
)

type pair struct {
	state int
	fires int
}

// symbolState is everything the engine knows about one symbol. Only the
// goroutine holding mu touches it, so ticks of one symbol are processed one
// at a time and in order.
type symbolState struct {
	mu   sync.Mutex
	dead bool // replaced after a failed commit; reload from the database

	sym    string
	eval   bool
	loaded bool

	hasTick   bool
	lastTS    int64
	price     float64
	prevValid bool // the previous tick can be used for crossings (no gap since)

	series []*series // one per rule.StreamIntervals entry
	pairs  map[int64]*pair
}

func newSymbolState(sym string) *symbolState {
	st := &symbolState{sym: sym, eval: rule.IsEval(sym), pairs: map[int64]*pair{}}
	keep := keepLive
	if st.eval {
		keep = keepEval
	}
	for _, iv := range rule.StreamIntervals {
		st.series = append(st.series, newSeries(iv, keep))
	}
	return st
}

func (st *symbolState) seriesFor(interval string) *series {
	for _, s := range st.series {
		if s.interval == interval {
			return s
		}
	}
	return nil
}

// gap records that ticks may be missing: no crossing across it, and the
// candles are rebuilt from the API.
func (st *symbolState) gap() {
	st.prevValid = false
	for _, s := range st.series {
		s.reset()
	}
}

func (st *symbolState) pair(ruleID int64) *pair {
	p, ok := st.pairs[ruleID]
	if !ok {
		p = &pair{}
		st.pairs[ruleID] = p
	}
	return p
}

type openCandle struct {
	Start int64   `json:"start"`
	Close float64 `json:"close"`
}

func (st *symbolState) openJSON() string {
	m := map[string]openCandle{}
	for _, s := range st.series {
		if s.open {
			m[s.interval] = openCandle{Start: s.openStart, Close: s.openClose}
		}
	}
	b, _ := json.Marshal(m)
	return string(b)
}

// load reads the saved state of a symbol: pair states for every symbol, and
// for EVAL: symbols also the last tick, open candles and closed candles.
func (st *symbolState) load(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT rule_id, state, fire_count FROM pair_state WHERE symbol = ?`, st.sym)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id int64
		p := &pair{}
		if err := rows.Scan(&id, &p.state, &p.fires); err != nil {
			_ = rows.Close()
			return err
		}
		st.pairs[id] = p
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if !st.eval {
		st.loaded = true
		return nil
	}
	var open string
	err = db.QueryRowContext(ctx, `SELECT last_ts, last_price, prev_valid, open_candles FROM eval_symbol WHERE symbol = ?`, st.sym).
		Scan(&st.lastTS, &st.price, &st.prevValid, &open)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		st.loaded = true
		return nil
	case err != nil:
		return err
	}
	st.hasTick = true
	opens := map[string]openCandle{}
	if err := json.Unmarshal([]byte(open), &opens); err != nil {
		return fmt.Errorf("open candles of %s: %w", st.sym, err)
	}
	for _, s := range st.series {
		rows, err := db.QueryContext(ctx, `SELECT start, close FROM (SELECT start, close FROM eval_candles
			WHERE symbol = ? AND interval = ? ORDER BY start DESC LIMIT ?) ORDER BY start`, st.sym, s.interval, keepEval)
		if err != nil {
			return err
		}
		for rows.Next() {
			var c candle
			if err := rows.Scan(&c.start, &c.close); err != nil {
				_ = rows.Close()
				return err
			}
			c.at = c.start
			s.closed = append(s.closed, c)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if oc, ok := opens[s.interval]; ok {
			s.open, s.openStart, s.openAt, s.openClose = true, oc.Start, st.lastTS, oc.Close
		}
	}
	st.loaded = true
	return nil
}
