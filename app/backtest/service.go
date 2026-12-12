// Package backtest replays a rule over the last N daily candles with the same
// evaluator the live engine uses.
package backtest

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
)

// MarketData is the daily data a backtest needs.
type MarketData interface {
	DailyCloses(ctx context.Context, symbol string, n int) ([]marketdata.Candle, error)
	DailyIndicator(ctx context.Context, ind *rule.Indicator, symbol string, n int) (map[string]float64, error)
	Field(ctx context.Context, symbol, field string) (rule.Value, error)
}

// Alert is one day on which the rule would have fired.
type Alert struct {
	Symbol      string          `json:"symbol"`
	TriggeredAt string          `json:"triggered_at"`
	Values      json.RawMessage `json:"values"`
}

// The API is public and a rule may name a thousand symbols, so the daily data
// backtests hold at once is bounded.
const (
	perRequest = 8  // symbols one backtest works on at a time
	maxLoaded  = 64 // symbols all backtests together hold in memory
)

// Service runs backtests.
type Service struct {
	md  MarketData
	sem chan struct{}
}

// NewService returns a backtest service.
func NewService(md MarketData) *Service {
	return &Service{md: md, sem: make(chan struct{}, maxLoaded)}
}

// needs lists the daily data a condition reads besides the closes. It refuses
// conditions that daily candles cannot answer.
func needs(c *rule.Condition) (inds []*rule.Indicator, fields []string, err error) {
	if c.News != nil {
		return nil, nil, &rule.ValidationError{Msg: "a news rule fires on press releases as they appear, " +
			"so it cannot be backtested: read its alerts"}
	}
	seen := map[string]bool{}
	c.Walk(func(o *rule.Operand) {
		switch {
		case o.Kind == rule.KindIndicator && o.Ind.Interval != rule.Interval1Day:
			err = &rule.ValidationError{Msg: fmt.Sprintf(
				"backtest runs on daily candles: indicator %s uses interval %s; use \"1day\" in rules you backtest",
				o.Ind.Name, o.Ind.Interval)}
		case o.Kind == rule.KindIndicator && !seen[o.Ind.Key]:
			seen[o.Ind.Key] = true
			inds = append(inds, o.Ind)
		case o.Kind == rule.KindField && !seen["f:"+o.Field]:
			seen["f:"+o.Field] = true
			fields = append(fields, o.Field)
		}
	})
	return inds, fields, err
}

// Run returns what r would have fired over the last days daily candles of
// each of its symbols. The day before the window sets the starting state,
// so a condition already true then does not fire on the first day.
func (s *Service) Run(ctx context.Context, r *rule.Rule, days int) ([]Alert, error) {
	inds, fields, err := needs(r.Cond)
	if err != nil {
		return nil, err
	}
	// The first failure, or the caller leaving, cancels the rest and is the
	// cause reported.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	results := make([][]Alert, len(r.Symbols))
	var wg sync.WaitGroup
	// A buffered channel is a counting semaphore: sending takes a place and
	// blocks while all are taken.
	mine := make(chan struct{}, perRequest)
	for i, sym := range r.Symbols {
		mine <- struct{}{}
		if ctx.Err() != nil {
			break // start no more downloads
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-mine }()
			var err error
			if results[i], err = s.symbol(ctx, r.Cond, sym, days, inds, fields); err != nil {
				cancel(fmt.Errorf("%s: %w", sym, err))
			}
		}()
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	out := []Alert{}
	for _, alerts := range results {
		out = append(out, alerts...)
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].TriggeredAt < out[b].TriggeredAt })
	return out, nil
}

// Point is a rule judged on the last closed daily candle of one symbol.
type Point struct {
	Date   string // YYYY-MM-DD of the candle
	Truth  rule.Truth
	Values string // JSON of the operand values
}

// latestDays is the default backtest window, so judging the latest candle
// and backtesting a rule read the same cached answers.
const latestDays = 30

// Latest judges r on symbol's last closed daily candle. A symbol without
// candles is Unknown.
func (s *Service) Latest(ctx context.Context, r *rule.Rule, symbol string) (Point, error) {
	inds, fields, err := needs(r.Cond)
	if err != nil {
		return Point{}, err
	}
	src, err := s.load(ctx, symbol, latestDays+2, inds, fields, true)
	if err != nil || len(src.candles) == 0 {
		return Point{}, err
	}
	src.day = len(src.candles) - 1
	t := rule.Evaluate(r.Cond, src)
	return Point{Date: src.candles[src.day].Date, Truth: t, Values: rule.ValuesJSON(r.Cond, src)}, nil
}

// load fetches one symbol's closes, indicators and fields. With keep false it
// only fills the cache: each piece is dropped as soon as it arrives.
func (s *Service) load(ctx context.Context, sym string, need int,
	inds []*rule.Indicator, fields []string, keep bool) (*daySource, error) {
	src := &daySource{inds: make(map[string]map[string]float64, len(inds)), fields: make(map[string]rule.Value, len(fields))}
	var mu sync.Mutex
	err := parallel(ctx, len(inds)+len(fields)+1, func(ctx context.Context, i int) error {
		switch {
		case i == 0:
			c, err := s.md.DailyCloses(ctx, sym, need)
			if keep {
				src.candles = c
			}
			return err
		case i <= len(inds):
			ind := inds[i-1]
			v, err := s.md.DailyIndicator(ctx, ind, sym, need)
			if keep {
				mu.Lock()
				src.inds[ind.Key] = v
				mu.Unlock()
			}
			return err
		default:
			f := fields[i-1-len(inds)]
			v, err := s.md.Field(ctx, sym, f)
			if keep {
				mu.Lock()
				src.fields[f] = v
				mu.Unlock()
			}
			return err
		}
	})
	if err != nil {
		return nil, err
	}
	return src, nil
}

func (s *Service) symbol(ctx context.Context, cond *rule.Condition, sym string, days int,
	inds []*rule.Indicator, fields []string) ([]Alert, error) {
	// days in the window, plus the day before it (starting state), plus
	// the day before that (the starting day's crossings need a previous).
	need := days + 2
	// Download first, holding no shared place: this can wait minutes for
	// credits, and a backtest whose data is cached must not wait behind it.
	if _, err := s.load(ctx, sym, need, inds, fields, false); err != nil {
		return nil, err
	}
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	// Read again, now from the cache. Only this copy is kept for the replay.
	src, err := s.load(ctx, sym, need, inds, fields, true)
	if err != nil {
		return nil, err
	}

	start := max(0, len(src.candles)-days)
	state := rule.Unknown
	if start > 0 {
		src.day = start - 1
		state = rule.Evaluate(cond, src)
	}
	var out []Alert
	for src.day = start; src.day < len(src.candles); src.day++ {
		t := rule.Evaluate(cond, src)
		if t == rule.True && state != rule.True {
			out = append(out, Alert{Symbol: sym, TriggeredAt: src.candles[src.day].Date,
				Values: json.RawMessage(rule.ValuesJSON(cond, src))})
		}
		if t != rule.Unknown {
			state = t
		}
	}
	return out, nil
}

// daySource gives operand values on one daily candle. It implements
// rule.Source.
type daySource struct {
	candles []marketdata.Candle
	inds    map[string]map[string]float64 // indicator key -> date -> value
	fields  map[string]rule.Value
	day     int
}

func (d *daySource) Current(o *rule.Operand) rule.Value { return d.at(o, d.day) }

func (d *daySource) Previous(o *rule.Operand) rule.Value { return d.at(o, d.day-1) }

func (d *daySource) at(o *rule.Operand, i int) rule.Value {
	switch o.Kind {
	case rule.KindValue:
		return rule.Num(o.Value)
	case rule.KindField:
		return d.fields[o.Field] // the current value, the same on every day
	}
	if i < 0 || i >= len(d.candles) {
		return rule.Value{}
	}
	if o.Kind == rule.KindPrice {
		return rule.Num(d.candles[i].Close)
	}
	if v, ok := d.inds[o.Ind.Key][d.candles[i].Date]; ok {
		return rule.Num(v)
	}
	return rule.Value{}
}

// parallel runs fn(0..n-1) concurrently and returns the first error.
func parallel(ctx context.Context, n int, fn func(context.Context, int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, n)
	for i := range n {
		go func() { errs <- fn(ctx, i) }()
	}
	var first error
	for range n {
		if err := <-errs; err != nil && first == nil {
			first = err
			cancel()
		}
	}
	return first
}
