package engine

import (
	"github.com/Awannit/alert-engine/app/rule"
)

// FieldSource resolves fundamentals for stream rules without blocking.
type FieldSource interface {
	// Lookup returns the cached value of field for symbol: Absent if the API
	// says the path does not exist, Missing while it is being fetched.
	Lookup(symbol, field string) rule.Value
}

// tickSource is what rules can see on one tick of one symbol. It implements
// rule.Source for the shared evaluator.
type tickSource struct {
	st        *symbolState
	prevOK    bool    // the previous tick is usable for crossings
	prevPrice float64 // price of the previous tick
	fields    FieldSource
}

// Current is the operand's value on this tick.
func (x *tickSource) Current(o *rule.Operand) rule.Value {
	switch o.Kind {
	case rule.KindValue:
		return rule.Num(o.Value)
	case rule.KindPrice:
		if !x.st.hasTick {
			return rule.Value{}
		}
		return rule.Num(x.st.price)
	case rule.KindIndicator:
		s := x.st.seriesFor(o.Ind.Interval)
		if s == nil {
			return rule.Value{} // 1day indicators are not computed on the stream
		}
		return s.indicator(o.Ind).cur
	case rule.KindField:
		return x.field(o.Field)
	}
	return rule.Value{}
}

// Previous is the operand's value on the previous tick. For a candle
// indicator that is its value before the candle that closed on this tick.
func (x *tickSource) Previous(o *rule.Operand) rule.Value {
	switch o.Kind {
	case rule.KindValue:
		return rule.Num(o.Value)
	case rule.KindPrice:
		if !x.prevOK {
			return rule.Value{}
		}
		return rule.Num(x.prevPrice)
	case rule.KindIndicator:
		if !x.prevOK {
			return rule.Value{}
		}
		s := x.st.seriesFor(o.Ind.Interval)
		if s == nil {
			return rule.Value{}
		}
		ind := s.indicator(o.Ind)
		if s.closedNow {
			return ind.prev
		}
		return ind.cur
	case rule.KindField:
		return x.field(o.Field)
	}
	return rule.Value{}
}

func (x *tickSource) field(f string) rule.Value {
	if x.st.eval || x.fields == nil {
		return rule.Value{S: rule.Absent} // EVAL: symbols have no fundamentals
	}
	return x.fields.Lookup(x.st.sym, f)
}
