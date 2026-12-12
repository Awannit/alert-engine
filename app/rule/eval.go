package rule

import (
	"encoding/json"
	"math"
)

// Truth is the three-valued result of a condition: data we do not have yet
// makes a result Unknown rather than false.
type Truth int8

// Truth values.
const (
	Unknown Truth = iota
	False
	True
)

// ValueState says whether an operand value can be compared.
type ValueState int8

// Value states. Absent is a value that does not exist (a fundamentals path
// the symbol lacks, a stream indicator with too few candles): every
// comparison with it is false. Missing is data we do not have yet (history
// still downloading, request failed): the comparison is Unknown.
const (
	Missing ValueState = iota
	Known
	Absent
)

// Value is one operand value.
type Value struct {
	V float64
	S ValueState
}

// Num returns a known value.
func Num(v float64) Value { return Value{V: v, S: Known} }

// Source gives operand values for one moment (a tick or a daily candle) and
// the moment before it. The live engine and the backtest each implement it,
// so both judge rules with the same Evaluate.
type Source interface {
	Current(o *Operand) Value
	Previous(o *Operand) Value
}

// Evaluate judges c. Every node is evaluated; groups combine with
// three-valued logic: all is False if any part is False, else Unknown if any
// part is Unknown; any is True if any part is True, else Unknown if any part
// is Unknown.
func Evaluate(c *Condition, s Source) Truth {
	switch {
	case c.News != nil:
		return Unknown // an event, not a state: see the daily worker
	case c.All != nil:
		res := True
		for _, sub := range c.All {
			switch Evaluate(sub, s) {
			case False:
				res = False
			case Unknown:
				if res != False {
					res = Unknown
				}
			}
		}
		return res
	case c.Any != nil:
		res := False
		for _, sub := range c.Any {
			switch Evaluate(sub, s) {
			case True:
				res = True
			case Unknown:
				if res != True {
					res = Unknown
				}
			}
		}
		return res
	}
	return compare(c, s)
}

func compare(c *Condition, s Source) Truth {
	l, r := s.Current(c.Left), s.Current(c.Right)
	if l.S == Absent || r.S == Absent {
		return False
	}
	if l.S == Missing || r.S == Missing {
		return Unknown
	}
	switch c.Op {
	case GT:
		return truth(l.V > r.V)
	case GTE:
		return truth(l.V >= r.V)
	case LT:
		return truth(l.V < r.V)
	case LTE:
		return truth(l.V <= r.V)
	}
	lp, rp := s.Previous(c.Left), s.Previous(c.Right)
	if lp.S != Known || rp.S != Known {
		return False // no usable previous value: not a crossing
	}
	if c.Op == CrossesAbove {
		return truth(lp.V <= rp.V && l.V > r.V)
	}
	return truth(lp.V >= rp.V && l.V < r.V)
}

func truth(b bool) Truth {
	if b {
		return True
	}
	return False
}

// ValuesJSON describes the non-constant operands of c for an alert's
// "values", for example {"price": 355.63, "rsi(1day,time_period=14)": 31.2}.
func ValuesJSON(c *Condition, s Source) string {
	m := map[string]float64{}
	c.Walk(func(o *Operand) {
		if o.Kind == KindValue {
			return
		}
		if v := s.Current(o); v.S == Known && !math.IsNaN(v.V) && !math.IsInf(v.V, 0) {
			m[o.Label()] = v.V
		}
	})
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}
