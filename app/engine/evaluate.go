package engine

import (
	"encoding/json"
	"math"

	"github.com/Awannit/alert-engine/app/rule"
)

// truth is the three-valued result of a condition.
type truth int8

const (
	unknownT truth = iota
	falseT
	trueT
)

// val is one operand value. A known value is a number; an absent value is a
// fundamentals path that does not exist (every comparison with it is false);
// an unknown value is data we do not have yet (not warmed up, not fetched).
type val struct {
	v  float64
	st int8
}

const (
	unknown int8 = iota
	known
	absent
)

func knownVal(v float64) val { return val{v: v, st: known} }

// FieldSource resolves fundamentals for stream rules without blocking.
type FieldSource interface {
	// Lookup returns the cached value of field for symbol, absent if the API
	// says the path does not exist, or unknown while it is being fetched.
	Lookup(symbol, field string) (float64, int8)
}

// evalCtx holds what one evaluation of one tick can see.
type evalCtx struct {
	st        *symbolState
	prevOK    bool    // the previous tick is usable for crossings
	prevPrice float64 // price of the previous tick
	fields    FieldSource
}

// eval evaluates every node (no short-circuit) and combines with
// three-valued logic: all is false if any part is false, else unknown if
// any part is unknown; any is true if any part is true, else unknown if any
// part is unknown.
func (x *evalCtx) eval(c *rule.Condition) truth {
	if c.All != nil {
		res := trueT
		for _, s := range c.All {
			switch x.eval(s) {
			case falseT:
				res = falseT
			case unknownT:
				if res != falseT {
					res = unknownT
				}
			}
		}
		return res
	}
	if c.Any != nil {
		res := falseT
		for _, s := range c.Any {
			switch x.eval(s) {
			case trueT:
				res = trueT
			case unknownT:
				if res != trueT {
					res = unknownT
				}
			}
		}
		return res
	}
	return x.compare(c)
}

func (x *evalCtx) compare(c *rule.Condition) truth {
	l, r := x.cur(c.Left), x.cur(c.Right)
	if l.st == absent || r.st == absent {
		return falseT
	}
	if l.st == unknown || r.st == unknown {
		return unknownT
	}
	if !c.Op.IsCrossing() {
		return boolT(cmp(c.Op, l.v, r.v))
	}
	lp, rp := x.prev(c.Left), x.prev(c.Right)
	if lp.st != known || rp.st != known {
		return falseT // no usable previous value: not a crossing
	}
	if c.Op == rule.CrossesAbove {
		return boolT(lp.v <= rp.v && l.v > r.v)
	}
	return boolT(lp.v >= rp.v && l.v < r.v)
}

func cmp(op rule.Op, a, b float64) bool {
	switch op {
	case rule.GT:
		return a > b
	case rule.GTE:
		return a >= b
	case rule.LT:
		return a < b
	case rule.LTE:
		return a <= b
	}
	return false
}

func boolT(b bool) truth {
	if b {
		return trueT
	}
	return falseT
}

// cur is the operand's value on this tick.
func (x *evalCtx) cur(o *rule.Operand) val {
	switch o.Kind {
	case rule.KindValue:
		return knownVal(o.Value)
	case rule.KindPrice:
		if !x.st.hasTick {
			return val{}
		}
		return knownVal(x.st.price)
	case rule.KindIndicator:
		s := x.st.seriesFor(o.Ind.Interval)
		if s == nil {
			return val{} // 1day indicators are not computed on the stream
		}
		return s.indicator(o.Ind).cur
	case rule.KindField:
		return x.field(o.Field)
	}
	return val{}
}

// prev is the operand's value on the previous tick.
func (x *evalCtx) prev(o *rule.Operand) val {
	switch o.Kind {
	case rule.KindValue:
		return knownVal(o.Value)
	case rule.KindPrice:
		if !x.prevOK {
			return val{}
		}
		return knownVal(x.prevPrice)
	case rule.KindIndicator:
		if !x.prevOK {
			return val{}
		}
		s := x.st.seriesFor(o.Ind.Interval)
		if s == nil {
			return val{}
		}
		ind := s.indicator(o.Ind)
		if s.closedNow {
			return ind.prev
		}
		return ind.cur
	case rule.KindField:
		return x.field(o.Field)
	}
	return val{}
}

func (x *evalCtx) field(f string) val {
	if x.st.eval || x.fields == nil {
		return val{st: absent} // EVAL: symbols have no fundamentals
	}
	v, st := x.fields.Lookup(x.st.sym, f)
	return val{v: v, st: st}
}

// values describes the operands of a firing rule, for the alert's "values".
func (x *evalCtx) values(c *rule.Condition) string {
	m := map[string]float64{}
	c.Walk(func(o *rule.Operand) {
		if o.Kind == rule.KindValue {
			return
		}
		if v := x.cur(o); v.st == known && !math.IsNaN(v.v) && !math.IsInf(v.v, 0) {
			m[o.Label()] = v.v
		}
	})
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}
