package engine

import (
	"github.com/Awannit/alert-engine/app/rule"
)

// tickSource is what rules can see on one tick of one symbol. It implements
// rule.Source for the shared evaluator. Stream rules hold no 1day data or
// fundamentals: rule.Parse rejects the mix.
type tickSource struct {
	st        *symbolState
	prevOK    bool    // the previous tick is usable for crossings
	prevPrice float64 // price of the previous tick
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
		if s == nil || x.pending(s) {
			return rule.Value{}
		}
		v := s.indicator(o.Ind).cur
		if v.S == rule.Missing {
			v.S = rule.Absent // too few candles: every comparison is false
		}
		return v
	}
	return rule.Value{}
}

// pending reports a live series whose history has not loaded. Its indicators
// stay unknown, even if our own ticks already give a number: nothing is
// decided on incomplete data, and a restart or reconnect cannot re-arm a rule
// and alert twice.
func (x *tickSource) pending(s *series) bool {
	return !x.st.eval && !s.warm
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
		if s == nil || x.pending(s) {
			return rule.Value{}
		}
		ind := s.indicator(o.Ind)
		if s.closedNow {
			return ind.prev
		}
		return ind.cur
	}
	return rule.Value{}
}
