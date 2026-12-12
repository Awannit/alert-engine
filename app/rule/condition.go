package rule

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Op is a comparison operator.
type Op string

// The six operators of the contract.
const (
	GT           Op = "gt"
	GTE          Op = "gte"
	LT           Op = "lt"
	LTE          Op = "lte"
	CrossesAbove Op = "crosses_above"
	CrossesBelow Op = "crosses_below"
)

// IsCrossing reports whether the operator compares against the previous tick.
func (o Op) IsCrossing() bool { return o == CrossesAbove || o == CrossesBelow }

// OperandKind says what an operand reads.
type OperandKind int

// Operand kinds.
const (
	KindValue OperandKind = iota
	KindPrice
	KindIndicator
	KindField
)

// Intervals the engine accepts.
const (
	Interval1Min  = "1min"
	Interval5Min  = "5min"
	Interval1H    = "1h"
	Interval1Day  = "1day"
	maxPeriod     = 1000
	maxDepth      = 64
	maxConditions = 2000
)

// StreamIntervals are the candle intervals built from ticks.
var StreamIntervals = []string{Interval1Min, Interval5Min, Interval1H}

// StreamIndicators are computed by the engine on stream candles.
var StreamIndicators = map[string][]string{
	"sma":    {"value"},
	"ema":    {"value"},
	"rsi":    {"value"},
	"roc":    {"value"},
	"macd":   {"macd", "macd_signal", "macd_hist"},
	"bbands": {"upper_band", "middle_band", "lower_band"},
}

// Indicator is a parsed indicator operand.
type Indicator struct {
	Name     string
	Interval string
	Output   string            // selected output; "" means the first the API lists
	Params   map[string]string // every other setting, passed to the API as given

	// Settings for stream indicators, with Twelve Data's defaults filled in.
	Period, Fast, Slow, Signal int
	SD                         float64
	OutputIndex                int

	// Key identifies one indicator calculation; rules with the same key share it.
	Key string
}

// Operand is one side of a comparison.
type Operand struct {
	Kind  OperandKind
	Value float64
	Ind   *Indicator
	Field string // endpoint.path for KindField
}

// Label names the operand in alert values.
func (o *Operand) Label() string {
	switch o.Kind {
	case KindPrice:
		return "price"
	case KindIndicator:
		return o.Ind.Key
	case KindField:
		return o.Field
	default:
		return strconv.FormatFloat(o.Value, 'g', -1, 64)
	}
}

// Condition is a node of the condition tree: a group (All or Any), a
// comparison (Left Op Right) or, only as the whole condition, News.
type Condition struct {
	All, Any    []*Condition
	Left, Right *Operand
	Op          Op
	News        *News
}

// News is an event rather than a state: it happens once for every new press
// release of a symbol.
type News struct {
	Contains string // only titles containing this, ignoring case
}

// Matches reports whether a release with this title counts.
func (n *News) Matches(title string) bool {
	return n.Contains == "" || strings.Contains(strings.ToLower(title), strings.ToLower(n.Contains))
}

// IsGroup reports whether the node is all/any.
func (c *Condition) IsGroup() bool { return c.All != nil || c.Any != nil }

// Walk calls fn for every operand in the tree.
func (c *Condition) Walk(fn func(*Operand)) {
	for _, s := range c.All {
		s.Walk(fn)
	}
	for _, s := range c.Any {
		s.Walk(fn)
	}
	if c.Left != nil {
		fn(c.Left)
		fn(c.Right)
	}
}

// ValidationError is a 400 with a reason that names the field to fix.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func bad(path, format string, args ...any) error {
	return &ValidationError{Msg: path + ": " + fmt.Sprintf(format, args...)}
}

type parser struct{ nodes int }

// ParseCondition parses and validates a condition. path prefixes errors.
func ParseCondition(raw json.RawMessage) (*Condition, error) {
	p := &parser{}
	return p.condition(raw, "condition", 0)
}

func (p *parser) condition(raw json.RawMessage, path string, depth int) (*Condition, error) {
	if depth > maxDepth {
		return nil, bad(path, "nested deeper than %d levels", maxDepth)
	}
	if p.nodes++; p.nodes > maxConditions {
		return nil, bad(path, "more than %d conditions", maxConditions)
	}
	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	if has(obj, "news") {
		return newsCondition(obj, path, depth)
	}
	_, hasAll := obj["all"]
	_, hasAny := obj["any"]
	_, hasOp := obj["op"]
	if hasAll && hasAny {
		return nil, bad(path, `use either "all" or "any", not both`)
	}
	if hasAll || hasAny {
		key := "all"
		if hasAny {
			key = "any"
		}
		var items []json.RawMessage
		if err := json.Unmarshal(obj[key], &items); err != nil || isNull(obj[key]) {
			return nil, bad(path+"."+key, "must be an array of conditions")
		}
		if len(items) == 0 {
			return nil, bad(path+"."+key, "must contain at least one condition")
		}
		subs := make([]*Condition, 0, len(items))
		for i, it := range items {
			s, err := p.condition(it, fmt.Sprintf("%s.%s[%d]", path, key, i), depth+1)
			if err != nil {
				return nil, err
			}
			subs = append(subs, s)
		}
		if hasAll {
			return &Condition{All: subs}, nil
		}
		return &Condition{Any: subs}, nil
	}
	_, hasLeft := obj["left"]
	_, hasRight := obj["right"]
	if !hasOp && !hasLeft && !hasRight {
		return nil, bad(path, `must be {"all": [...]}, {"any": [...]}, {"left": ..., "op": ..., "right": ...} or {"news": {}}`)
	}
	var opStr string
	if err := json.Unmarshal(obj["op"], &opStr); err != nil || !hasOp {
		return nil, bad(path+".op", "is required: one of gt, gte, lt, lte, crosses_above, crosses_below")
	}
	op := Op(strings.ToLower(strings.TrimSpace(opStr)))
	switch op {
	case GT, GTE, LT, LTE, CrossesAbove, CrossesBelow:
	default:
		return nil, bad(path+".op", "unknown operator %q: use gt, gte, lt, lte, crosses_above or crosses_below", opStr)
	}
	if !hasLeft {
		return nil, bad(path+".left", "is required")
	}
	if !hasRight {
		return nil, bad(path+".right", "is required")
	}
	left, err := operand(obj["left"], path+".left")
	if err != nil {
		return nil, err
	}
	right, err := operand(obj["right"], path+".right")
	if err != nil {
		return nil, err
	}
	return &Condition{Left: left, Op: op, Right: right}, nil
}

func newsCondition(obj map[string]json.RawMessage, path string, depth int) (*Condition, error) {
	if depth > 0 {
		return nil, bad(path+".news", "news must be the whole condition: it cannot be combined inside all or any")
	}
	if len(obj) != 1 {
		return nil, bad(path, `a news condition is just {"news": {}}: remove the other keys`)
	}
	settings, err := object(obj["news"], path+".news")
	if err != nil {
		return nil, err
	}
	n := &News{}
	for k, v := range settings {
		if k != "contains" {
			return nil, bad(path+".news."+k, `unknown setting: only "contains" is accepted`)
		}
		if err := json.Unmarshal(v, &n.Contains); err != nil {
			return nil, bad(path+".news.contains", "must be a string")
		}
		n.Contains = strings.TrimSpace(n.Contains)
	}
	return &Condition{News: n}, nil
}

var (
	nameRe     = regexp.MustCompile(`^[a-z0-9_]+$`)
	endpointRe = regexp.MustCompile(`^[a-z0-9_]+$`)
)

func operand(raw json.RawMessage, path string) (*Operand, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	switch {
	case has(obj, "value"):
		v, ok := number(obj["value"])
		if !ok {
			return nil, bad(path+".value", "must be a number")
		}
		return &Operand{Kind: KindValue, Value: v}, nil
	case has(obj, "price"):
		return &Operand{Kind: KindPrice}, nil
	case has(obj, "indicator"):
		ind, err := indicator(obj["indicator"], path+".indicator")
		if err != nil {
			return nil, err
		}
		return &Operand{Kind: KindIndicator, Ind: ind}, nil
	case has(obj, "field"):
		var f string
		if err := json.Unmarshal(obj["field"], &f); err != nil {
			return nil, bad(path+".field", `must be a string like "statistics.valuations_metrics.trailing_pe"`)
		}
		f = strings.TrimSpace(f)
		parts := strings.Split(f, ".")
		if len(parts) < 2 || !endpointRe.MatchString(parts[0]) || slicesHasEmpty(parts) {
			return nil, bad(path+".field", `must be "<endpoint>.<path>", for example "statistics.valuations_metrics.trailing_pe"`)
		}
		return &Operand{Kind: KindField, Field: f}, nil
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return nil, bad(path, "unknown operand %v: use value, price, indicator or field", keys)
}

func indicator(raw json.RawMessage, path string) (*Indicator, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	var name, interval string
	if err := json.Unmarshal(obj["name"], &name); err != nil || strings.TrimSpace(name) == "" {
		return nil, bad(path+".name", "is required, for example \"rsi\"")
	}
	name = strings.ToLower(strings.TrimSpace(name))
	if !nameRe.MatchString(name) {
		return nil, bad(path+".name", "%q is not an indicator name", name)
	}
	if err := json.Unmarshal(obj["interval"], &interval); err != nil || strings.TrimSpace(interval) == "" {
		return nil, bad(path+".interval", "is required: one of 1min, 5min, 1h, 1day")
	}
	interval = strings.TrimSpace(interval)
	switch interval {
	case Interval1Min, Interval5Min, Interval1H, Interval1Day:
	default:
		return nil, bad(path+".interval", "unsupported interval %q: use 1min, 5min or 1h for stream rules, 1day for daily rules", interval)
	}
	ind := &Indicator{Name: name, Interval: interval, Params: map[string]string{}}
	for k, v := range obj {
		if k == "name" || k == "interval" {
			continue
		}
		s, ok := scalar(v)
		if !ok {
			return nil, bad(path+"."+k, "must be a number or a string")
		}
		if k == "output" {
			ind.Output = strings.ToLower(s)
			continue
		}
		ind.Params[k] = s
	}
	if err := checkOutput(ind, path); err != nil {
		return nil, err
	}
	if interval == Interval1Day {
		ind.Key = key(ind)
		return ind, nil
	}
	if err := streamSettings(ind, path); err != nil {
		return nil, err
	}
	ind.Key = key(ind)
	return ind, nil
}

// checkOutput validates "output" for the indicators whose lines we know.
// A single-line indicator's own name (or "value") means its only line.
func checkOutput(ind *Indicator, path string) error {
	outputs, ok := StreamIndicators[ind.Name]
	if !ok || ind.Output == "" {
		return nil // other daily indicators are checked against the API answer
	}
	if len(outputs) == 1 {
		if ind.Output != ind.Name && ind.Output != outputs[0] {
			return bad(path+".output", "%s has one line: omit output or use %q", ind.Name, ind.Name)
		}
		ind.Output = ""
		return nil
	}
	if !slices.Contains(outputs, ind.Output) {
		return bad(path+".output", "%s outputs are %s", ind.Name, strings.Join(outputs, ", "))
	}
	return nil
}

// streamSettings fills and checks the settings the engine computes itself.
func streamSettings(ind *Indicator, path string) error {
	outputs, ok := StreamIndicators[ind.Name]
	if !ok {
		return bad(path+".name", "indicator %q is not available on stream intervals: use sma, ema, rsi, macd, bbands or roc, or interval 1day", ind.Name)
	}
	intParam := func(k string, def int) (int, error) {
		s, ok := ind.Params[k]
		if !ok {
			return def, nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || f != math.Trunc(f) || f < 1 || f > maxPeriod {
			return 0, bad(path+"."+k, "must be a whole number from 1 to %d", maxPeriod)
		}
		return int(f), nil
	}
	if st, ok := ind.Params["series_type"]; ok && strings.ToLower(st) != "close" {
		return bad(path+".series_type", "only \"close\" is supported on stream intervals")
	}
	var err error
	switch ind.Name {
	case "sma", "ema":
		ind.Period, err = intParam("time_period", 9)
	case "rsi":
		ind.Period, err = intParam("time_period", 14)
	case "roc":
		ind.Period, err = intParam("time_period", 9)
	case "macd":
		if ind.Fast, err = intParam("fast_period", 12); err == nil {
			if ind.Slow, err = intParam("slow_period", 26); err == nil {
				ind.Signal, err = intParam("signal_period", 9)
			}
		}
		if err == nil && ind.Fast >= ind.Slow {
			err = bad(path+".fast_period", "must be smaller than slow_period")
		}
	case "bbands":
		if ind.Period, err = intParam("time_period", 20); err == nil {
			ind.SD = 2
			if s, ok := ind.Params["sd"]; ok {
				f, perr := strconv.ParseFloat(s, 64)
				if perr != nil || f <= 0 || math.IsInf(f, 0) {
					err = bad(path+".sd", "must be a positive number")
				}
				ind.SD = f
			}
			if mt, ok := ind.Params["ma_type"]; ok && strings.ToUpper(mt) != "SMA" && err == nil {
				err = bad(path+".ma_type", "only SMA is supported on stream intervals")
			}
		}
	}
	if err != nil {
		return err
	}
	ind.OutputIndex = 0
	if ind.Output != "" {
		idx := -1
		for i, o := range outputs {
			if o == ind.Output {
				idx = i
			}
		}
		if idx < 0 {
			return bad(path+".output", "%s outputs are %s", ind.Name, strings.Join(outputs, ", "))
		}
		ind.OutputIndex = idx
	}
	return nil
}

// key builds a stable identity for one indicator calculation.
func key(ind *Indicator) string {
	var b strings.Builder
	b.WriteString(ind.Name)
	b.WriteString("(")
	b.WriteString(ind.Interval)
	if ind.Interval == Interval1Day {
		ks := make([]string, 0, len(ind.Params))
		for k := range ind.Params {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		for _, k := range ks {
			fmt.Fprintf(&b, ",%s=%s", k, ind.Params[k])
		}
	} else {
		switch ind.Name {
		case "macd":
			fmt.Fprintf(&b, ",%d,%d,%d", ind.Fast, ind.Slow, ind.Signal)
		case "bbands":
			fmt.Fprintf(&b, ",%d,%g", ind.Period, ind.SD)
		default:
			fmt.Fprintf(&b, ",%d", ind.Period)
		}
	}
	if ind.Output != "" {
		b.WriteString(",")
		b.WriteString(ind.Output)
	}
	b.WriteString(")")
	return b.String()
}

func object(raw json.RawMessage, path string) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, bad(path, "must be a JSON object")
	}
	return obj, nil
}

func has(obj map[string]json.RawMessage, k string) bool {
	_, ok := obj[k]
	return ok
}

func isNull(raw json.RawMessage) bool { return bytes.Equal(bytes.TrimSpace(raw), []byte("null")) }

// number accepts a JSON number or a numeric string.
func number(raw json.RawMessage) (float64, bool) {
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		return f, true
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

// scalar turns a JSON number, string or bool into its text form.
func scalar(raw json.RawMessage) (string, bool) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s), true
	}
	var n json.Number
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&n); err == nil {
		return n.String(), true
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return strconv.FormatBool(b), true
	}
	return "", false
}

func slicesHasEmpty(parts []string) bool {
	for _, p := range parts {
		if p == "" {
			return true
		}
	}
	return false
}
