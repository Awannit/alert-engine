package engine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Awannit/alert-engine/app/alert"
)

// After a gap (restart, reconnect, dropped tick) the saved state decides: a
// condition that became true meanwhile alerts once, late; one that stayed
// true does not repeat; a crossing that happened inside the gap stays silent.
func TestGapPolicy(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "BTC/USD")
	f.rule(crossAbove100, "BTC/USD")
	send := func(at time.Duration, price float64, gap bool) {
		f.eng.ProcessLive("BTC/USD", []Tick{liveTick(t0.Add(at), price, gap)})
	}
	send(0, 90, false)
	send(time.Second, 110, true)
	f.want(1, "late alert from the level rule; the crossing was not seen")
	send(2*time.Second, 120, true)
	f.want(1, "still true: no repeat")
	f.restart()
	send(3*time.Second, 120, false)
	f.want(1, "still true after a restart")
}

func TestCrossingIsNotRemembered(t *testing.T) {
	f := newFixture(t)
	// The crossing happens while the other part is false; it must not fire
	// when that part turns true later.
	f.rule(`{"all":[`+crossAbove100+`,{"left":{"price":{}},"op":"gt","right":{"value":105}}]}`, "EVAL:A")
	f.send("EVAL:A", 0, 99, 101, 110)
	f.want(0, "crossing not remembered")
}

func TestRepeatsAtOneTimestamp(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "EVAL:A")
	ts := t0.UnixMicro()
	var ticks []Tick
	for _, p := range []float64{99, 101, 99, 101} {
		ticks = append(ticks, Tick{Symbol: "EVAL:A", Price: p, TS: ts})
	}
	if err := f.eng.ProcessEval(ticks); err != nil {
		t.Fatal(err)
	}
	f.want(2, "every false to true is its own alert")
}

func TestSinceIsInclusiveWithEqualTimes(t *testing.T) {
	f := newFixture(t)
	f.rule(above100, "EVAL:A", "EVAL:B", "EVAL:C")
	if err := f.eng.ProcessEval([]Tick{
		{Symbol: "EVAL:A", Price: 101, TS: t0.UnixMicro()},
		{Symbol: "EVAL:B", Price: 101, TS: t0.UnixMicro()},
		{Symbol: "EVAL:C", Price: 101, TS: t0.UnixMicro()},
	}); err != nil {
		t.Fatal(err)
	}
	all := f.alerts()
	detected, err := time.Parse(time.RFC3339Nano, all[0].DetectedAt)
	if err != nil || len(all) != 3 {
		t.Fatal(len(all), err)
	}
	got, err := alert.NewRepository(f.db).Since(context.Background(), "u", detected.UnixMicro())
	if err != nil || len(got) != 3 {
		t.Fatalf("since = detected_at returns %d alerts, want 3 (%v)", len(got), err)
	}
}

// Requests that share symbols in different orders must neither deadlock nor
// lose ticks, and no alert may appear after a rule's delete returned.
func TestOverlappingRequestsAndDelete(t *testing.T) {
	f := newFixture(t)
	doomed := f.rule(above100, "EVAL:A", "EVAL:B")
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 30 {
				a, b := "EVAL:A", "EVAL:B"
				if w%2 == 1 {
					a, b = b, a
				}
				ts := t0.UnixMicro() // one time for all: order between requests is free
				price := float64(99 + 2*(i%2))
				if err := f.eng.ProcessEval([]Tick{{Symbol: a, Price: price, TS: ts}, {Symbol: b, Price: price, TS: ts}}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	if ok, err := f.rules.Delete("u", doomed.ID); !ok || err != nil {
		t.Fatal(ok, err)
	}
	after := len(f.alerts())
	wg.Wait()
	if n := len(f.alerts()); n != after {
		t.Fatalf("%d alerts appeared after the delete returned", n-after)
	}
}
