// Package rule parses, validates, stores and indexes alert rules.
package rule

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
)

// EvalPrefix marks symbols that only receive ticks from POST /eval/ticks.
const EvalPrefix = "EVAL:"

const maxSymbols = 1000

// Rule is an active rule. Rules never change after creation.
type Rule struct {
	ID        int64
	UserID    string
	Name      string
	Symbols   []string
	Condition json.RawMessage // exactly as the user sent it
	Cond      *Condition
	Daily     bool // evaluated on daily candles (1day indicators or fields, no stream indicators)
	CreatedAt int64
}

const maxSymbolLen = 64

// ValidSymbol reports whether s can be one symbol. A comma would be read as
// a list by the WebSocket API, so it could subscribe far more than one.
func ValidSymbol(s string) bool {
	if len(s) > maxSymbolLen {
		return false
	}
	return !strings.ContainsFunc(s, func(r rune) bool {
		return r == ',' || unicode.IsSpace(r) || unicode.IsControl(r)
	})
}

// NormalizeSymbol trims a symbol and upper-cases it. For EVAL: symbols only
// the prefix is upper-cased; the rest is kept exactly.
func NormalizeSymbol(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= len(EvalPrefix) && strings.EqualFold(s[:len(EvalPrefix)], EvalPrefix) {
		return EvalPrefix + s[len(EvalPrefix):]
	}
	return strings.ToUpper(s)
}

// IsEval reports whether a normalized symbol is an EVAL: symbol.
func IsEval(s string) bool { return strings.HasPrefix(s, EvalPrefix) }

type body struct {
	Name      *json.RawMessage `json:"name"`
	Symbols   *json.RawMessage `json:"symbols"`
	Condition *json.RawMessage `json:"condition"`
}

// Parse validates a create-rule body. Errors are *ValidationError.
func Parse(raw []byte) (*Rule, error) {
	var b body
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, &ValidationError{Msg: "body: must be a JSON object with name, symbols and condition (" + jsonErr(err) + ")"}
	}
	var name string
	if b.Name == nil || json.Unmarshal(*b.Name, &name) != nil || strings.TrimSpace(name) == "" {
		return nil, bad("name", "is required: a non-empty string")
	}
	if b.Symbols == nil {
		return nil, bad("symbols", `is required: a non-empty array like ["EUR/USD"]`)
	}
	var rawSyms []json.RawMessage
	if err := json.Unmarshal(*b.Symbols, &rawSyms); err != nil || rawSyms == nil {
		return nil, bad("symbols", `must be an array of strings like ["EUR/USD"]`)
	}
	seen := map[string]bool{}
	var syms []string
	for i, rs := range rawSyms {
		var s string
		if err := json.Unmarshal(rs, &s); err != nil {
			return nil, bad(fmt.Sprintf("symbols[%d]", i), "must be a string")
		}
		s = NormalizeSymbol(s)
		if s == "" || s == EvalPrefix {
			return nil, bad(fmt.Sprintf("symbols[%d]", i), "must not be empty")
		}
		if !ValidSymbol(s) {
			return nil, bad(fmt.Sprintf("symbols[%d]", i),
				"%q is not a symbol: one symbol per array item, without commas or spaces, at most %d characters", s, maxSymbolLen)
		}
		if !seen[s] {
			seen[s] = true
			syms = append(syms, s)
		}
	}
	if len(syms) == 0 {
		return nil, bad("symbols", "must contain at least one symbol")
	}
	if len(syms) > maxSymbols {
		return nil, bad("symbols", "at most %d symbols per rule", maxSymbols)
	}
	if b.Condition == nil || isNull(*b.Condition) {
		return nil, bad("condition", "is required")
	}
	cond, err := ParseCondition(*b.Condition)
	if err != nil {
		return nil, err
	}
	if daily, stream := dataUsed(cond); daily && stream {
		return nil, bad("condition", "mixes stream indicators (1min, 5min, 1h) with 1day indicators or fields, "+
			"which is not supported: make one rule with the stream intervals and another with 1day and field operands")
	}
	r := &Rule{Name: strings.TrimSpace(name), Symbols: syms, Condition: compact(*b.Condition), Cond: cond}
	r.Daily = isDaily(cond)
	return r, nil
}

// isDaily: a rule with a 1day indicator or a field is evaluated on daily
// candles; everything else runs on ticks.
func isDaily(c *Condition) bool {
	daily, stream := dataUsed(c)
	return daily && !stream
}

// dataUsed reports whether c reads daily data (1day indicators, fields) and
// stream indicators. A price alone is neither.
func dataUsed(c *Condition) (daily, stream bool) {
	c.Walk(func(o *Operand) {
		switch {
		case o.Kind == KindField:
			daily = true
		case o.Kind == KindIndicator && o.Ind.Interval == Interval1Day:
			daily = true
		case o.Kind == KindIndicator:
			stream = true
		}
	})
	return daily, stream
}

// Hydrate rebuilds the parsed condition of a rule loaded from the database.
func (r *Rule) Hydrate() error {
	cond, err := ParseCondition(r.Condition)
	if err != nil {
		return err
	}
	r.Cond = cond
	r.Daily = isDaily(cond)
	return nil
}

func compact(raw json.RawMessage) json.RawMessage {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return raw
	}
	return buf.Bytes()
}

func jsonErr(err error) string {
	s := err.Error()
	if len(s) > 120 {
		s = s[:120]
	}
	return s
}
