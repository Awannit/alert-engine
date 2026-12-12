package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Awannit/alert-engine/app/alert"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/store"
)

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

type fixture struct {
	t     *testing.T
	path  string
	db    *store.Store
	rules *rule.Service
	index *rule.Index
	eng   *Engine
}

// open builds the engine on a database file; calling it again after close
// is a restart.
func (f *fixture) open() {
	f.t.Helper()
	db, err := store.Open(f.path, false)
	if err != nil {
		f.t.Fatal(err)
	}
	f.db = db
	f.index = rule.NewIndex()
	f.rules = rule.NewService(db, f.index, 500)
	if _, err := f.rules.Load(context.Background()); err != nil {
		f.t.Fatal(err)
	}
	f.eng = New(db, f.index, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func (f *fixture) restart() {
	f.t.Helper()
	if err := f.db.Close(); err != nil {
		f.t.Fatal(err)
	}
	f.open()
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{t: t, path: filepath.Join(t.TempDir(), "a.db")}
	f.open()
	t.Cleanup(func() { _ = f.db.Close() })
	return f
}

func (f *fixture) rule(cond string, symbols ...string) *rule.Rule {
	f.t.Helper()
	list := ""
	for i, s := range symbols {
		if i > 0 {
			list += ","
		}
		list += fmt.Sprintf("%q", s)
	}
	r, err := f.rules.Create("u", []byte(`{"name":"r","symbols":[`+list+`],"condition":`+cond+`}`))
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

// send posts one tick per price for sym, one second apart from offset.
func (f *fixture) send(sym string, offset time.Duration, prices ...float64) {
	f.t.Helper()
	var ticks []Tick
	for i, p := range prices {
		ticks = append(ticks, Tick{Symbol: sym, Price: p, TS: t0.Add(offset + time.Duration(i)*time.Second).UnixMicro()})
	}
	if err := f.eng.ProcessEval(ticks); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) alerts() []alert.Alert {
	f.t.Helper()
	a, err := alert.NewRepository(f.db).Since(context.Background(), "u", 0)
	if err != nil {
		f.t.Fatal(err)
	}
	return a
}

func (f *fixture) want(n int, when string) {
	f.t.Helper()
	if got := len(f.alerts()); got != n {
		f.t.Fatalf("%s: got %d alerts, want %d", when, got, n)
	}
}

const (
	above100      = `{"left":{"price":{}},"op":"gt","right":{"value":100}}`
	crossAbove100 = `{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}`
)

func TestFiresOnceThenRearms(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "EVAL:A")
	f.send("EVAL:A", 0, 99, 101, 102, 103)
	f.want(1, "stays true")
	f.send("EVAL:A", time.Minute, 99, 101)
	f.want(2, "false then true again")
}

func TestCrossing(t *testing.T) {
	f := newFixture(t)
	f.rule(crossAbove100, "EVAL:A")
	f.send("EVAL:A", 0, 101, 102)
	f.want(0, "no previous value below")
	f.send("EVAL:A", time.Minute, 99, 101, 103)
	f.want(1, "one crossing")
}

func TestOlderTickRejectsWholeRequest(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "EVAL:A", "EVAL:B")
	f.send("EVAL:A", time.Minute, 50)
	err := f.eng.ProcessEval([]Tick{
		{Symbol: "EVAL:B", Price: 200, TS: t0.Add(2 * time.Minute).UnixMicro()},
		{Symbol: "EVAL:A", Price: 200, TS: t0.UnixMicro()},
	})
	var te *TickError
	if !errors.As(err, &te) || te.Index != 1 {
		t.Fatalf("want a TickError for ticks[1], got %v", err)
	}
	f.want(0, "nothing applied, not even the good tick")
	f.send("EVAL:A", time.Minute, 200) // the same time as the last tick is accepted
	f.want(1, "equal timestamp")
}

func TestRestartDoesNotRepeatAlerts(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "EVAL:A")
	f.send("EVAL:A", 0, 101)
	f.restart()
	f.send("EVAL:A", time.Minute, 102)
	f.want(1, "still true after restart")
	f.send("EVAL:A", 2*time.Minute, 99, 101)
	f.want(2, "re-armed after restart")
}

func TestRestartKeepsCandlesAndCrossingState(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1min","time_period":3}}}`, "EVAL:A")
	f.rule(crossAbove100, "EVAL:A")
	f.send("EVAL:A", 0, 10)
	f.send("EVAL:A", time.Minute, 10)
	f.send("EVAL:A", 2*time.Minute, 10)
	f.restart()
	f.want(0, "not ready yet")
	f.send("EVAL:A", 3*time.Minute, 101) // closes the third candle
	f.want(2, "sma from saved candles, and a crossing against the saved price")
}

func TestUnknownDoesNotBlockAny(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"any":[`+above100+`,{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}]}`, "EVAL:A")
	f.rule(`{"all":[`+above100+`,{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}]}`, "EVAL:A")
	f.send("EVAL:A", 0, 101)
	f.want(1, "any fires on the true part; all waits for the indicator")
}

func TestNoAlertAfterDelete(t *testing.T) {
	f := newFixture(t)
	r := f.rule(above100, "EVAL:A")
	if ok, err := f.rules.Delete("u", r.ID); !ok || err != nil {
		t.Fatal(ok, err)
	}
	f.send("EVAL:A", 0, 101)
	f.want(0, "deleted rule")
}

func TestConcurrentSymbols(t *testing.T) {
	f := newFixture(t)
	const symbols, rounds = 40, 10
	var names []string
	for i := range symbols {
		names = append(names, fmt.Sprintf("EVAL:S%d", i))
	}
	f.rule(crossAbove100, names...)
	var wg sync.WaitGroup
	for _, n := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range rounds {
				f.send(n, time.Duration(i)*time.Minute, 99, 101)
			}
		}()
	}
	wg.Wait()
	alerts := f.alerts()
	if len(alerts) != symbols*rounds {
		t.Fatalf("got %d alerts, want %d", len(alerts), symbols*rounds)
	}
	seen := map[string]bool{}
	for _, a := range alerts {
		key := a.Symbol + a.TriggeredAt
		if seen[key] {
			t.Fatalf("duplicate alert %s", key)
		}
		seen[key] = true
	}
}

// Ticks that could not be saved are counted as lost, never as applied.
func TestFailedCommitIsNotCountedAsApplied(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"left":{"price":{}},"op":"gt","right":{"value":100}}`, "BTC/USD")
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0, 90, false)})
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}
	f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0.Add(time.Second), 110, false), liveTick(t0.Add(2*time.Second), 111, false)})
	if applied, failed := f.eng.Ticks.Load(), f.eng.Failed.Load(); applied != 1 || failed != 2 {
		t.Fatalf("applied %d, failed %d; want 1 and 2", applied, failed)
	}
	f.open() // for the fixture's cleanup
}

// A slow database delays the answer to /eval/ticks: it is never sent before
// the alerts are durable.
func TestEvalWaitsForASlowCommit(t *testing.T) {
	f := newFixture(t)
	f.rule(`{"left":{"price":{}},"op":"gt","right":{"value":100}}`, "EVAL:A")
	blocked, release := make(chan struct{}), make(chan struct{})
	go func() {
		_ = f.db.Write(func(*store.Tx) error {
			close(blocked)
			<-release
			return nil
		})
	}()
	<-blocked
	done := make(chan error, 1)
	go func() { done <- f.eng.ProcessEval([]Tick{{Symbol: "EVAL:A", Price: 101, TS: t0.UnixMicro()}}) }()
	select {
	case err := <-done:
		t.Fatalf("acknowledged before the commit (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	f.want(1, "after the slow commit")
}
