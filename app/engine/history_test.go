package engine

import (
	"testing"
	"time"
)

// sma3 above 0 needs three closed 1min candles.
const smaReady = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"gt","right":{"value":0}}`

func candles(from time.Time, closes ...float64) []Candle {
	out := make([]Candle, len(closes))
	for i, c := range closes {
		out[i] = Candle{Start: from.Add(time.Duration(i) * time.Minute).UnixMicro(), Close: c}
	}
	return out
}

func liveTick(at time.Time, price float64, gap bool) Tick {
	return Tick{Symbol: "BTC/USD", Price: price, TS: at.UnixMicro(), Gap: gap}
}

func TestHistoryMakesIndicatorsReady(t *testing.T) {
	f := newFixture(t)
	f.rule(smaReady, "BTC/USD")
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0, 10, false)})
	f.want(0, "no history yet")
	missing, err := f.eng.Missing("BTC/USD", []string{"1min"})
	if err != nil || len(missing) != 1 {
		t.Fatal(missing, err)
	}
	// The API's last candle is the one the first tick is in: it is left out.
	history := candles(t0.Add(-3*time.Minute), 7, 8, 9, 99)
	if err := f.eng.AddHistory("BTC/USD", "1min", missing["1min"], t0.UnixMicro(), history); err != nil {
		t.Fatal(err)
	}
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0.Add(time.Second), 10, false)})
	f.want(1, "ready from history")
	if v := string(f.alerts()[0].Values); v != `{"sma(1min,3)":8}` {
		t.Fatalf("values %s, want the average of 7, 8, 9", v)
	}
	if missing, _ := f.eng.Missing("BTC/USD", []string{"1min"}); len(missing) != 0 {
		t.Fatalf("still missing %v", missing)
	}
}

func TestGapDiscardsCandlesAndStaleHistory(t *testing.T) {
	f := newFixture(t)
	f.rule(smaReady, "BTC/USD")
	missing, err := f.eng.Missing("BTC/USD", []string{"1min"})
	if err != nil {
		t.Fatal(err)
	}
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0, 10, true)})
	// A download that started before the gap is ignored.
	if err := f.eng.AddHistory("BTC/USD", "1min", missing["1min"], t0.UnixMicro(),
		candles(t0.Add(-3*time.Minute), 7, 8, 9)); err != nil {
		t.Fatal(err)
	}
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0.Add(time.Second), 10, false)})
	f.want(0, "stale history discarded")
	if again, _ := f.eng.Missing("BTC/USD", []string{"1min"}); len(again) != 1 {
		t.Fatal("history must be fetched again after a gap")
	}
}

// With no tick yet, the API's forming candle is continued by the first ticks,
// so the minute it covers is not lost even if it ends before a tick arrives.
func TestFormingCandleFromHistoryIsContinued(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"gt","right":{"value":0}}`, "BTC/USD")
	missing, err := f.eng.Missing("BTC/USD", []string{"1min"})
	if err != nil {
		t.Fatal(err)
	}
	// Downloaded during the minute t0: 9 is still forming.
	if err := f.eng.AddHistory("BTC/USD", "1min", missing["1min"], t0.Add(30*time.Second).UnixMicro(),
		candles(t0.Add(-2*time.Minute), 7, 8, 9)); err != nil {
		t.Fatal(err)
	}
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0.Add(time.Minute), 100, false)})
	f.want(1, "the first tick closes the forming candle")
	if v := string(f.alerts()[0].Values); v != `{"sma(1min,3)":8}` {
		t.Fatalf("values %s, want the average of 7, 8, 9", v)
	}
}
