package rule

import (
	"encoding/json"
	"strings"
	"testing"
)

func ruleBody(symbols, condition string) []byte {
	return []byte(`{"name":"n","symbols":` + symbols + `,"condition":` + condition + `}`)
}

const gt = `{"left":{"price":{}},"op":"gt","right":{"value":1}}`

func TestParseRejects(t *testing.T) {
	cases := []struct {
		name, symbols, condition, want string
	}{
		{"comma in symbol", `["BTC/USD,ETH/USD"]`, gt, "symbols[0]"},
		{"space in symbol", `["BTC USD"]`, gt, "symbols[0]"},
		{"no symbols", `[]`, gt, "symbols"},
		{"bad interval", `["A"]`, `{"left":{"indicator":{"name":"rsi","interval":"13min"}},"op":"lt","right":{"value":1}}`, "interval"},
		{"bad operator", `["A"]`, `{"left":{"price":{}},"op":"between","right":{"value":1}}`, "operator"},
		{"empty all", `["A"]`, `{"all":[]}`, "all"},
		{"bad stream output", `["A"]`, `{"left":{"indicator":{"name":"macd","interval":"5min","output":"x"}},"op":"gt","right":{"value":1}}`, "output"},
		{"bad daily output", `["A"]`, `{"left":{"indicator":{"name":"bbands","interval":"1day","output":"x"}},"op":"gt","right":{"value":1}}`, "output"},
		{"non-price indicator on stream", `["A"]`, `{"left":{"indicator":{"name":"obv","interval":"5min"}},"op":"gt","right":{"value":1}}`, "name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(ruleBody(c.symbols, c.condition))
			if _, ok := err.(*ValidationError); !ok || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v, want a validation error mentioning %q", err, c.want)
			}
		})
	}
}

func TestParseAccepts(t *testing.T) {
	for name, condition := range map[string]string{
		"numeric string value":  `{"left":{"price":{}},"op":"gt","right":{"value":"1.5"}}`,
		"first line by default": `{"left":{"indicator":{"name":"macd","interval":"1day"}},"op":"gt","right":{"value":1}}`,
		"picked line":           `{"left":{"indicator":{"name":"macd","interval":"5min","output":"macd_hist"}},"op":"gt","right":{"value":1}}`,
		"own name as output":    `{"left":{"indicator":{"name":"sma","interval":"1day","output":"sma"}},"op":"gt","right":{"value":1}}`,
		"deep nesting":          strings.Repeat(`{"all":[{"any":[`, 8) + gt + strings.Repeat(`]}]}`, 8),
		"field":                 `{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"lt","right":{"value":5}}`,
	} {
		t.Run(name, func(t *testing.T) {
			r, err := Parse(ruleBody(`["eur/usd","EUR/USD"]`, condition))
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Symbols) != 1 || r.Symbols[0] != "EUR/USD" || !json.Valid(r.Condition) {
				t.Fatalf("symbols %v", r.Symbols)
			}
		})
	}
}

// fixed returns values by the price operand's position: left or right.
type fixed struct{ cur, prev map[*Operand]Value }

func (f fixed) Current(o *Operand) Value  { return f.cur[o] }
func (f fixed) Previous(o *Operand) Value { return f.prev[o] }

func TestThreeValuedLogic(t *testing.T) {
	// leaf makes a comparison that is true, false or unknown on demand.
	src := fixed{cur: map[*Operand]Value{}}
	leaf := func(want Truth) *Condition {
		l, r := &Operand{}, &Operand{}
		src.cur[r] = Num(0)
		switch want {
		case True:
			src.cur[l] = Num(1)
		case False:
			src.cur[l] = Num(-1)
		}
		return &Condition{Left: l, Right: r, Op: GT}
	}
	for _, c := range []struct{ a, b, all, any Truth }{
		{True, True, True, True},
		{True, False, False, True},
		{True, Unknown, Unknown, True},
		{False, False, False, False},
		{False, Unknown, False, Unknown},
		{Unknown, Unknown, Unknown, Unknown},
	} {
		for _, pair := range [][2]Truth{{c.a, c.b}, {c.b, c.a}} {
			parts := []*Condition{leaf(pair[0]), leaf(pair[1])}
			if got := Evaluate(&Condition{All: parts}, src); got != c.all {
				t.Errorf("all(%v) = %v, want %v", pair, got, c.all)
			}
			if got := Evaluate(&Condition{Any: parts}, src); got != c.any {
				t.Errorf("any(%v) = %v, want %v", pair, got, c.any)
			}
		}
	}
}

func TestAbsentFieldIsFalse(t *testing.T) {
	l, r := &Operand{}, &Operand{}
	src := fixed{cur: map[*Operand]Value{l: {S: Absent}, r: Num(0)}}
	for _, op := range []Op{GT, GTE, LT, LTE, CrossesAbove, CrossesBelow} {
		if got := Evaluate(&Condition{Left: l, Right: r, Op: op}, src); got != False {
			t.Errorf("%s with an absent field = %v, want false", op, got)
		}
	}
}

// A stream indicator cannot be combined with 1day data: the daily side would
// never resolve on ticks, so the rule is refused with the reason.
func TestMixedIntervals(t *testing.T) {
	rsi := func(iv string) string {
		return `{"left":{"indicator":{"name":"rsi","interval":"` + iv + `"}},"op":"lt","right":{"value":40}}`
	}
	const price = `{"left":{"price":{}},"op":"gt","right":{"value":1}}`
	const field = `{"left":{"field":"statistics.valuations_metrics.trailing_pe"},"op":"gt","right":{"value":1}}`
	for name, c := range map[string]struct {
		cond      string
		ok, daily bool
	}{
		"two stream intervals": {`{"all":[` + rsi("1min") + `,` + rsi("1h") + `]}`, true, false},
		"price and 1day":       {`{"all":[` + price + `,` + rsi("1day") + `]}`, true, true},
		"price and field":      {`{"all":[` + price + `,` + field + `]}`, true, true},
		"stream and 1day":      {`{"all":[` + rsi("5min") + `,` + rsi("1day") + `]}`, false, false},
		"stream and field":     {`{"any":[{"all":[` + rsi("1min") + `]},{"all":[` + field + `]}]}`, false, false},
	} {
		r, err := Parse([]byte(`{"name":"x","symbols":["AAPL"],"condition":` + c.cond + `}`))
		switch {
		case c.ok && (err != nil || r.Daily != c.daily):
			t.Errorf("%s: %v", name, err)
		case !c.ok && (err == nil || !strings.Contains(err.Error(), "1day")):
			t.Errorf("%s: accepted or unclear reason: %v", name, err)
		}
	}
}

func TestNewsCondition(t *testing.T) {
	body := func(cond string) []byte {
		return []byte(`{"name":"n","symbols":["AAPL"],"condition":` + cond + `}`)
	}
	for _, ok := range []string{`{"news":{}}`, `{"news":{"contains":"dividend"}}`} {
		r, err := Parse(body(ok))
		if err != nil || !r.Daily || r.Cond.News == nil {
			t.Fatalf("%s: %+v, %v", ok, r, err)
		}
	}
	for _, bad := range []string{
		`{"news":true}`, `{"news":{"since":"today"}}`, `{"news":{"contains":5}}`, `{"news":{},"op":"gt"}`,
		`{"all":[{"news":{}},{"left":{"price":{}},"op":"gt","right":{"value":1}}]}`,
	} {
		if _, err := Parse(body(bad)); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
}
