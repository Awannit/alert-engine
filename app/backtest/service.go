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

// Service runs backtests. At most maxRunning compute at once; the rest wait.
type Service struct {
	md  MarketData
	sem chan struct{}
}

// NewService returns a backtest service.
func NewService(md MarketData, maxRunning int) *Service {
	return &Service{md: md, sem: make(chan struct{}, maxRunning)}
}

// Run returns what r would have fired over the last days daily candles of
// each of its symbols. The day before the window sets the starting state,
// so a condition already true then does not fire on the first day.
func (s *Service) Run(ctx context.Context, r *rule.Rule, days int) ([]Alert, error) {
	var inds []*rule.Indicator
	var fields []string
	var bad error
	seen := map[string]bool{}
	r.Cond.Walk(func(o *rule.Operand) {
		switch {
		case o.Kind == rule.KindIndicator && o.Ind.Interval != rule.Interval1Day:
			bad = &rule.ValidationError{Msg: fmt.Sprintf(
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
	if bad != nil {
		return nil, bad
	}
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	results := make([][]Alert, len(r.Symbols))
	errs := make([]error, len(r.Symbols))
	var wg sync.WaitGroup
	for i, sym := range r.Symbols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = s.symbol(ctx, r.Cond, sym, days, inds, fields)
		}()
	}
	wg.Wait()
	out := []Alert{}
	for i := range r.Symbols {
		if errs[i] != nil {
			return nil, fmt.Errorf("%s: %w", r.Symbols[i], errs[i])
		}
		out = append(out, results[i]...)
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].TriggeredAt < out[b].TriggeredAt })
	return out, nil
}

func (s *Service) symbol(ctx context.Context, cond *rule.Condition, sym string, days int,
	inds []*rule.Indicator, fields []string) ([]Alert, error) {
	// days in the window, plus the day before it (starting state), plus
	// the day before that (the starting day's crossings need a previous).
	need := days + 2
	src := &daySource{inds: make(map[string]map[string]float64, len(inds)), fields: make(map[string]rule.Value, len(fields))}
	var mu sync.Mutex
	err := parallel(ctx, len(inds)+len(fields)+1, func(ctx context.Context, i int) error {
		switch {
		case i == 0:
			c, err := s.md.DailyCloses(ctx, sym, need)
			src.candles = c
			return err
		case i <= len(inds):
			ind := inds[i-1]
			v, err := s.md.DailyIndicator(ctx, ind, sym, need)
			mu.Lock()
			src.inds[ind.Key] = v
			mu.Unlock()
			return err
		default:
			f := fields[i-1-len(inds)]
			v, err := s.md.Field(ctx, sym, f)
			mu.Lock()
			src.fields[f] = v
			mu.Unlock()
			return err
		}
	})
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
