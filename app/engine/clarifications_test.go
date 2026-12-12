package engine

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
)

// minuteTicks feeds EVAL: ticks, each at its own minute offset.
func (f *fixture) minuteTicks(sym string, at []int, prices ...float64) {
	f.t.Helper()
	for i, m := range at {
		f.send(sym, time.Duration(m)*time.Minute, prices[i])
	}
}

// live feeds one live tick: market minute m after t0, arriving at its start.
func (f *fixture) live(m int, price float64) {
	ts := t0.Add(time.Duration(m) * time.Minute).UnixMicro()
	f.eng.ProcessLive("BTC/USD", []Tick{{Symbol: "BTC/USD", Price: price, TS: ts, At: ts}})
}

// warm loads an empty history for BTC/USD, as for a symbol with no past
// candles. Until then its live indicators stay unknown.
func (f *fixture) warm(intervals ...string) {
	f.t.Helper()
	missing, err := f.eng.Missing("BTC/USD", intervals)
	if err != nil || len(missing) != len(intervals) {
		f.t.Fatal(missing, err)
	}
	for iv, epoch := range missing {
		if err := f.eng.AddHistory("BTC/USD", iv, epoch, nil); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *fixture) values(i int) map[string]float64 {
	f.t.Helper()
	m := map[string]float64{}
	if err := json.Unmarshal(f.alerts()[i].Values, &m); err != nil {
		f.t.Fatal(err)
	}
	return m
}

// smaOver is "the last closed 1min candle is above v".
func smaOver(interval, v string) string {
	return `{"left":{"indicator":{"name":"sma","interval":"` + interval + `","time_period":1}},"op":"gt","right":{"value":` + v + `}}`
}

const smaCrosses100 = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"crosses_above","right":{"value":100}}`

func TestOutputSelection(t *testing.T) {
	f := newFixture(t)
	line := func(name, extra string) string {
		return `{"left":{"indicator":{"name":"` + name + `","interval":"1min"` + extra + `}},"op":"gt","right":{"value":-1000}}`
	}
	const macd = `,"fast_period":2,"slow_period":3,"signal_period":2`
	for _, cond := range []string{
		line("macd", macd), line("macd", macd+`,"output":"macd_signal"`), line("macd", macd+`,"output":"macd_hist"`),
		line("bbands", `,"time_period":3`), line("bbands", `,"time_period":3,"output":"lower_band"`),
	} {
		f.rule(`{"all":[`+cond+`,{"left":{"price":{}},"op":"gt","right":{"value":99}}]}`, "EVAL:A")
	}
	f.minuteTicks("EVAL:A", []int{0, 1, 2, 3, 4, 5}, 10, 20, 40, 30, 60, 100)
	f.want(5, "every line is ready")
	v := map[string]float64{}
	for i := range 5 {
		for k, x := range f.values(i) {
			v[k] = x
		}
	}
	var m, s, h, upper, lower float64
	for k, x := range v {
		switch {
		case strings.Contains(k, "macd_signal"):
			s = x
		case strings.Contains(k, "macd_hist"):
			h = x
		case strings.Contains(k, "macd"):
			m = x
		case strings.Contains(k, "lower_band"):
			lower = x
		case strings.Contains(k, "bbands"):
			upper = x
		}
	}
	if math.Abs(m-s-h) > 1e-9 || m == s {
		t.Fatalf("macd %v, signal %v, hist %v: %v", m, s, h, v)
	}
	// The last three closes are 40, 30, 60: the bands sit around their mean.
	mean := (40.0 + 30 + 60) / 3
	if upper <= mean || lower >= mean || math.Abs((upper+lower)/2-mean) > 1e-9 {
		t.Fatalf("bands %v and %v around %v: %v", upper, lower, mean, v)
	}
}

// Minutes without ticks make no candle: the average is over the last three
// candles that exist.
func TestEmptyIntervalsMakeNoCandle(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"gt","right":{"value":0}}`, "EVAL:A")
	f.minuteTicks("EVAL:A", []int{0, 5, 10}, 10, 20, 30)
	f.want(0, "only two closed candles")
	f.minuteTicks("EVAL:A", []int{15}, 99)
	f.want(1, "third candle closed")
	for _, v := range f.values(0) {
		if v != 20 {
			t.Fatalf("sma %v, want 20", v)
		}
	}
}

// An indicator without enough candles makes its comparison false, so a rule
// re-arms through it.
func TestUnreadyIndicatorIsFalse(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"any":[`+above100+`,{"left":{"indicator":{"name":"sma","interval":"1min","time_period":50}},"op":"gt","right":{"value":0}}]}`, "EVAL:A")
	f.send("EVAL:A", 0, 101, 99)
	f.restart()
	f.send("EVAL:A", 2*time.Second, 101)
	f.want(2, "true, false, true")
}

func TestRuleFiresWhenIndicatorBecomesReady(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}`, "EVAL:A")
	f.minuteTicks("EVAL:A", []int{0, 1}, 10, 11)
	f.want(0, "one closed candle")
	f.restart()
	f.minuteTicks("EVAL:A", []int{2, 3}, 12, 13)
	f.want(1, "ready once, then stays true")
}

// While a live symbol's history downloads, the result is unknown and the
// saved state stays; once loaded, too few candles count as false.
func TestLiveUnreadyKeepsStateUntilHistoryLoads(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"any":[`+above100+`,{"left":{"indicator":{"name":"sma","interval":"1min","time_period":50}},"op":"gt","right":{"value":0}}]}`, "BTC/USD")
	f.live(0, 101)
	f.live(0, 99)
	f.live(0, 101)
	f.want(1, "history not loaded: the 99 tick is unknown, not false")
	missing, err := f.eng.Missing("BTC/USD", []string{"1min"})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.eng.AddHistory("BTC/USD", "1min", missing["1min"], candles(t0.Add(-time.Minute), 5)); err != nil {
		t.Fatal(err)
	}
	f.live(0, 99)
	f.live(0, 101)
	f.want(2, "history loaded but short: false re-arms")
}

func TestIndicatorCrossesOnlyOnTheClosingTick(t *testing.T) {
	f := newFixture(t)
	plain := f.rule(smaCrosses100, "EVAL:A")
	f.rule(`{"all":[`+smaCrosses100+`,{"left":{"price":{}},"op":"gt","right":{"value":1000}}]}`, "EVAL:A")
	f.minuteTicks("EVAL:A", []int{0, 1}, 90, 110)
	f.want(0, "candle at 90 closed")
	f.minuteTicks("EVAL:A", []int{2}, 111) // closes 110: the crossing
	f.send("EVAL:A", 2*time.Minute+time.Second, 2000, 2001)
	f.want(1, "later ticks of the same candle are not a crossing")
	if a := f.alerts()[0]; a.RuleID != fmtID(plain.ID) || a.TriggeredAt != "2026-12-12T15:02:00.000Z" {
		t.Fatalf("%+v", a)
	}
}

func TestAlertTimes(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "BTC/USD", "EVAL:A")
	at := time.Now().Truncate(time.Millisecond)
	source := at.Truncate(time.Minute)
	f.eng.ProcessLive("BTC/USD", []Tick{{Symbol: "BTC/USD", Price: 101, TS: source.UnixMicro(), At: at.UnixMicro()}})
	f.send("EVAL:A", 0, 101)
	times := func(sym string) (trig, src, rec, det int64) {
		t.Helper()
		err := f.db.Read().QueryRow(`SELECT triggered_at, source_at, received_at, detected_at FROM alerts WHERE symbol = ?`, sym).
			Scan(&trig, &src, &rec, &det)
		if err != nil {
			t.Fatal(err)
		}
		return trig, src, rec, det
	}
	trig, src, rec, det := times("BTC/USD")
	if trig != at.UnixMicro() || rec != at.UnixMicro() || src != source.UnixMicro() || det < rec {
		t.Fatalf("live: triggered %d source %d received %d detected %d", trig, src, rec, det)
	}
	trig, src, rec, det = times("EVAL:A")
	if trig != t0.UnixMicro() || src != t0.UnixMicro() || rec < at.UnixMicro() || det < rec {
		t.Fatalf("eval: triggered %d source %d received %d detected %d", trig, src, rec, det)
	}
	if f.eng.Detect.Summary().Count != 1 { // live alerts only
		t.Fatalf("latency samples %+v", f.eng.Detect.Summary())
	}
}

// A late event of an earlier minute fixes that candle's close. It is not the
// latest price.
func TestLateEventCorrectsItsCandle(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "BTC/USD")
	f.rule(smaOver("1min", "100"), "BTC/USD")
	f.warm("1min")
	f.live(0, 90)
	f.live(1, 95)
	f.live(0, 120)
	f.want(0, "the late price is not evaluated")
	f.live(1, 96)
	f.want(1, "the next tick sees the corrected candle")
	if f.values(0)["sma(1min,1)"] != 120 || f.eng.Corrections.Load() != 1 {
		t.Fatal(f.values(0), f.eng.Corrections.Load())
	}
	f.live(0, 130)
	f.live(1, 97)
	f.want(1, "still true: a correction cannot repeat an alert")
}

func TestCorrectionNeverCreatesACrossing(t *testing.T) {
	f := newFixture(t)
	f.rule(smaCrosses100, "BTC/USD")
	f.warm("1min")
	f.live(0, 90)
	f.live(1, 95)
	f.live(0, 120) // lifts the closed candle over the level
	f.live(1, 96)
	f.live(2, 97)
	f.want(0, "no candle closed across the level")
}

// In a longer candle only its last minute owns the close.
func TestLateEventInALongerCandle(t *testing.T) {
	f := newFixture(t)
	f.rule(smaOver("5min", "100"), "BTC/USD")
	f.warm("5min")
	f.live(0, 10)
	f.live(4, 20)
	f.live(5, 30) // closes the 5min candle at 20
	f.live(2, 500)
	f.live(5, 31)
	f.want(0, "minute 2 does not set the close")
	if f.eng.LateIgnored.Load() != 1 {
		t.Fatal("minute 2 has no candle of its own")
	}
	f.live(4, 200)
	f.live(5, 32)
	f.want(1, "minute 4 does")
}

func TestLateEventNeverCreatesACandle(t *testing.T) {
	f := newFixture(t)
	f.rule(smaOver("1min", "100"), "BTC/USD")
	f.warm("1min")
	f.live(0, 90)
	f.live(2, 95)
	f.live(1, 500)
	f.live(2, 96)
	f.want(0, "the empty minute stays empty")
	if f.eng.LateIgnored.Load() != 1 {
		t.Fatal(f.eng.LateIgnored.Load())
	}
}

func fmtID(id int64) string { return strconv.FormatInt(id, 10) }
