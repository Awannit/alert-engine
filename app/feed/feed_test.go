package feed

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Awannit/alert-engine/app/alert"
	"github.com/Awannit/alert-engine/app/engine"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/store"
	"github.com/gorilla/websocket"
)

// fakeTwelveData is a local stand-in for the price WebSocket. Tests never
// open a connection to the real service.
type fakeTwelveData struct {
	mu      sync.Mutex
	conn    *websocket.Conn
	symbols map[string]bool // subscribed on the current connection
	conns   int
	silent  bool // stop answering, as a stalled connection would
	quiet   bool // accept subscriptions without confirming them
}

func (s *fakeTwelveData) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.conn, s.symbols, s.conns = conn, map[string]bool{}, s.conns+1
	s.mu.Unlock()
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var msg struct {
			Action string
			Params struct{ Symbols string }
		}
		_ = json.Unmarshal(data, &msg)
		s.mu.Lock()
		switch {
		case s.silent:
		case msg.Action == "heartbeat":
			_ = conn.WriteJSON(map[string]any{"event": "heartbeat", "status": "ok"})
		case msg.Action == "subscribe":
			var ok []map[string]string
			for _, sym := range strings.Split(msg.Params.Symbols, ",") {
				s.symbols[sym] = true
				ok = append(ok, map[string]string{"symbol": sym})
			}
			if !s.quiet {
				_ = conn.WriteJSON(map[string]any{"event": "subscribe-status", "status": "ok", "success": ok})
			}
		}
		s.mu.Unlock()
	}
}

func (s *fakeTwelveData) price(sym string, p float64) { s.priceAt(sym, p, time.Now()) }

func (s *fakeTwelveData) priceAt(sym string, p float64, stamp time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.conn.WriteJSON(map[string]any{"event": "price", "symbol": sym, "price": p, "timestamp": stamp.Unix()})
}

func (s *fakeTwelveData) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.conn.Close()
	s.symbols = map[string]bool{}
}

func (s *fakeTwelveData) state() (conns int, symbols map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]bool{}
	for k := range s.symbols {
		out[k] = true
	}
	return s.conns, out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type rig struct {
	db     *store.Store
	server *fakeTwelveData
	rules  *rule.Service
	alerts *alert.Repository
	feed   *Feed
}

func start(t *testing.T, stall time.Duration, history ...History) *rig {
	t.Helper()
	server := &fakeTwelveData{}
	hs := httptest.NewServer(server)
	db, err := store.Open(filepath.Join(t.TempDir(), "a.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	index := rule.NewIndex()
	eng := engine.New(db, index, log)
	f := New(Options{APIKey: "test-key", URL: "ws" + strings.TrimPrefix(hs.URL, "http"),
		MaxSymbols: 500, Workers: 4, StallTimeout: stall}, index, eng, log)
	if len(history) > 0 {
		f.history = history[0]
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		hs.Close()
		_ = db.Close()
	})
	return &rig{db: db, server: server, rules: rule.NewService(db, index, 500), alerts: alert.NewRepository(db), feed: f}
}

func (r *rig) rule(t *testing.T, cond string, symbol string) {
	t.Helper()
	_, err := r.rules.Create("u", []byte(`{"name":"r","symbols":["`+symbol+`"],"condition":`+cond+`}`))
	if err != nil {
		t.Fatal(err)
	}
}

func (r *rig) list(t *testing.T) []alert.Alert {
	t.Helper()
	a, err := r.alerts.Since(context.Background(), "u", 0)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func (r *rig) count() int {
	a, err := r.alerts.Since(context.Background(), "u", 0)
	if err != nil {
		return -1
	}
	return len(a)
}

func (r *rig) waitSubscribed(t *testing.T, sym string) {
	t.Helper()
	eventually(t, "subscription to "+sym, func() bool { _, s := r.server.state(); return s[sym] })
}

func TestSubscribeAlertReconnect(t *testing.T) {
	r := start(t, time.Minute)
	r.rule(t, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "BTC/USD")
	r.rule(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}`, "BTC/USD")
	r.waitSubscribed(t, "BTC/USD")
	r.server.price("BTC/USD", 90)
	eventually(t, "the price rule", func() bool { return r.count() == 1 })

	r.server.drop()
	eventually(t, "reconnect", func() bool { n, s := r.server.state(); return n == 2 && s["BTC/USD"] })
	r.server.price("BTC/USD", 110) // first tick after a gap: not a crossing
	r.server.price("BTC/USD", 90)
	time.Sleep(200 * time.Millisecond)
	if n := r.count(); n != 1 {
		t.Fatalf("after the gap: %d alerts, want 1", n)
	}
	r.server.price("BTC/USD", 110)
	eventually(t, "the crossing", func() bool { return r.count() == 2 })

	r.rule(t, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "ETH/USD")
	r.waitSubscribed(t, "ETH/USD")
}

func TestStalledConnectionIsRebuilt(t *testing.T) {
	r := start(t, 2*time.Second)
	r.rule(t, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "BTC/USD")
	r.waitSubscribed(t, "BTC/USD")
	r.server.mu.Lock()
	r.server.silent = true
	r.server.mu.Unlock()
	eventually(t, "a new connection", func() bool { n, _ := r.server.state(); return n >= 2 })
	r.server.mu.Lock()
	r.server.silent = false
	r.server.mu.Unlock()
	eventually(t, "resubscribe and alert", func() bool {
		if _, s := r.server.state(); s["BTC/USD"] {
			r.server.price("BTC/USD", 5)
		}
		return r.count() == 1
	})
}

func TestEvictsLongestIdleOnlyWhenFull(t *testing.T) {
	f := New(Options{MaxSymbols: 2, Workers: 1}, rule.NewIndex(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(f.disp.stop)
	now := time.Now()
	plan := func(demand map[string]int, at time.Duration) (string, string) {
		add, remove := f.plan(demand, now.Add(at))
		return strings.Join(add, ","), strings.Join(remove, ",")
	}
	plan(map[string]int{"A": 1}, 0)
	plan(map[string]int{"A": 1, "B": 1}, 0)
	if _, rm := plan(map[string]int{"B": 1}, time.Second); rm != "" {
		t.Fatalf("A is idle but there is room: removed %q", rm)
	}
	add, rm := plan(map[string]int{"B": 1, "C": 1}, 2*time.Second)
	if add != "C" || rm != "A" {
		t.Fatalf("add %q remove %q, want C and A", add, rm)
	}
	if add, rm := plan(map[string]int{"B": 1, "C": 1, "D": 1}, 3*time.Second); add != "" || rm != "" {
		t.Fatalf("no idle symbol to drop: add %q remove %q", add, rm)
	}
}

func TestFullQueueDropsAndMarksGap(t *testing.T) {
	d := newDispatcher(nil, 0) // no workers: the queue can only fill up
	t.Cleanup(d.stop)
	for i := range queueLimit + 5 {
		d.push(engine.Tick{Symbol: "BTC/USD", Price: float64(i)})
	}
	if d.depth() != queueLimit || d.Dropped.Load() != 5 {
		t.Fatalf("depth %d dropped %d", d.depth(), d.Dropped.Load())
	}
	q := d.queue("BTC/USD")
	q.ticks = nil
	d.push(engine.Tick{Symbol: "BTC/USD", Price: 1})
	if !q.ticks[0].Gap {
		t.Fatal("the first tick after a drop must be marked as following a gap")
	}
}

// A fatal error from Twelve Data ends the SDK client for good; the feed
// must build a new one and carry on.
func TestRecoversFromRejectedKey(t *testing.T) {
	server := &fakeTwelveData{}
	var rejected atomic.Bool
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rejected.CompareAndSwap(false, true) {
			http.Error(w, `{"status":"error","code":401,"message":"invalid api key"}`, http.StatusUnauthorized)
			return
		}
		server.ServeHTTP(w, r)
	}))
	db, err := store.Open(filepath.Join(t.TempDir(), "a.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	index := rule.NewIndex()
	f := New(Options{APIKey: "test-key", URL: "ws" + strings.TrimPrefix(hs.URL, "http"),
		MaxSymbols: 500, Workers: 1, StallTimeout: time.Minute}, index, engine.New(db, index, log), log)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		hs.Close()
		_ = db.Close()
	})
	eventually(t, "a connection after the rejection", func() bool { n, _ := server.state(); return n == 1 })
}

// The feed's timestamp names a market minute; the alert is stamped with the
// time the price arrived.
func TestLiveAlertUsesArrivalTime(t *testing.T) {
	r := start(t, time.Minute)
	r.rule(t, `{"left":{"price":{}},"op":"gt","right":{"value":100}}`, "BTC/USD")
	eventually(t, "a subscription", func() bool { _, s := r.server.state(); return s["BTC/USD"] })
	before := time.Now()
	r.server.priceAt("BTC/USD", 101, before.Add(-time.Minute).Truncate(time.Minute))
	var got []alert.Alert
	eventually(t, "the alert", func() bool {
		got, _ = r.alerts.Since(context.Background(), "u", 0)
		return len(got) == 1
	})
	at, err := time.Parse(time.RFC3339Nano, got[0].TriggeredAt)
	if err != nil || at.Before(before.Truncate(time.Millisecond)) || at.After(time.Now()) {
		t.Fatalf("triggered_at %s, sent at %s (%v)", got[0].TriggeredAt, before.UTC(), err)
	}
}

// slowHistory answers only when released, and records what was asked. Its
// candles close at 7, 8 and 9, the last three minutes before the request.
type slowHistory struct {
	release chan struct{}
	asked   atomic.Int64
}

func newSlowHistory() *slowHistory { return &slowHistory{release: make(chan struct{})} }

func (h *slowHistory) Intraday(ctx context.Context, _, _ string, _ int) ([]marketdata.Bar, error) {
	h.asked.Add(1)
	start := time.Now().UTC().Truncate(time.Minute).Add(-3 * time.Minute)
	select {
	case <-h.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return []marketdata.Bar{{Start: start, Close: 7}, {Start: start.Add(time.Minute), Close: 8}, {Start: start.Add(2 * time.Minute), Close: 9}}, nil
}

const smaPositive = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}`

// History is asked for only once prices are flowing, ticks that arrive during
// the download are kept, and the very first one is judged with the history in.
func TestTicksDuringHistoryLoadAreKept(t *testing.T) {
	history := newSlowHistory()
	r := start(t, time.Minute, history)
	r.server.mu.Lock()
	r.server.quiet = true
	r.server.mu.Unlock()
	r.rule(t, smaPositive, "ETH/USD")
	eventually(t, "the subscription", func() bool { _, s := r.server.state(); return s["ETH/USD"] })
	time.Sleep(1500 * time.Millisecond)
	if n := history.asked.Load(); n != 0 {
		t.Fatal("history asked for before the stream was confirmed")
	}

	// The first price confirms the stream.
	r.server.price("ETH/USD", 1)
	eventually(t, "the history request, with the tick held", func() bool {
		return history.asked.Load() == 1 && r.feed.disp.depth() == 1
	})
	if n := r.feed.eng.Ticks.Load(); n != 0 {
		t.Fatalf("applied %d ticks before the history arrived", n)
	}
	released := time.Now()
	close(history.release)
	eventually(t, "an alert from the very first tick", func() bool { return r.count() == 1 })

	a := r.list(t)[0]
	if v := string(a.Values); v != `{"sma(1min,2)":8.5}` {
		t.Fatalf("values %s, want the average of 8 and 9 from history", v)
	}
	// Arrival time, not the time it was processed.
	triggered, _ := time.Parse(time.RFC3339Nano, a.TriggeredAt)
	detected, _ := time.Parse(time.RFC3339Nano, a.DetectedAt)
	if triggered.After(released) || detected.Before(released.Truncate(time.Millisecond)) {
		t.Fatalf("released %s, triggered %s, detected %s", released, a.TriggeredAt, a.DetectedAt)
	}
}

// Price rules never wait: alone, or on a symbol that also has indicator rules.
func TestPriceRulesDoNotWaitForHistory(t *testing.T) {
	history := newSlowHistory() // never released
	r := start(t, time.Minute, history)
	above := `{"left":{"price":{}},"op":"gt","right":{"value":100}}`
	r.rule(t, above, "BTC/USD")
	r.rule(t, above, "ETH/USD")
	r.rule(t, smaPositive, "ETH/USD")
	eventually(t, "the subscriptions", func() bool {
		_, s := r.server.state()
		return s["BTC/USD"] && s["ETH/USD"]
	})
	r.server.price("BTC/USD", 101)
	r.server.price("ETH/USD", 101)
	eventually(t, "both price alerts", func() bool { return r.count() == 2 })
}

// If the history is late, the ticks are processed after the wait, but the
// indicator rules stay pending, however many candles the ticks have built.
func TestLateHistoryLeavesIndicatorRulesPending(t *testing.T) {
	history := newSlowHistory()
	r := start(t, time.Minute, history)
	r.feed.warmWait = 200 * time.Millisecond
	r.rule(t, smaPositive, "ETH/USD")
	eventually(t, "the subscription", func() bool { _, s := r.server.state(); return s["ETH/USD"] })
	now := time.Now()
	for m := 3; m >= 0; m-- { // three candles close: enough for sma(2)
		r.server.priceAt("ETH/USD", 1, now.Add(-time.Duration(m)*time.Minute))
	}
	eventually(t, "the held ticks", func() bool { return r.feed.eng.Ticks.Load() == 4 })
	if r.count() != 0 {
		t.Fatal("an alert from candles whose history had not loaded")
	}
	close(history.release)
	eventually(t, "the history", func() bool { return r.feed.warmed.Load() == 1 })
	r.server.price("ETH/USD", 1)
	eventually(t, "the rule, once ready", func() bool { return r.count() == 1 })
}

// While the database is stuck, a symbol's queue fills and further ticks are
// dropped and counted. Afterwards the queue drains, and the drop is treated
// as a gap: nothing is repeated, and the rule keeps working.
func TestSlowDatabaseDropsAreCountedAndRecovered(t *testing.T) {
	r := start(t, time.Minute)
	r.rule(t, `{"left":{"price":{}},"op":"gt","right":{"value":100}}`, "BTC/USD")
	eventually(t, "the subscription", func() bool { _, s := r.server.state(); return s["BTC/USD"] })

	blocked, release := make(chan struct{}), make(chan struct{})
	go func() {
		_ = r.db.Write(func(*store.Tx) error {
			close(blocked)
			<-release
			return nil
		})
	}()
	<-blocked
	const sent = 2000
	for range sent {
		r.server.price("BTC/USD", 101)
	}
	eventually(t, "every price to arrive", func() bool { return r.feed.prices.Load() == sent })
	if r.feed.disp.Dropped.Load() == 0 {
		t.Fatal("nothing was dropped")
	}
	close(release)
	handled := func() int64 { return r.feed.eng.Ticks.Load() + r.feed.disp.Dropped.Load() }
	eventually(t, "the queue to drain", func() bool { return r.feed.disp.depth() == 0 && handled() == sent })
	eventually(t, "the one alert", func() bool { return r.count() == 1 })

	r.server.price("BTC/USD", 90)
	r.server.price("BTC/USD", 110)
	eventually(t, "the next crossing", func() bool { return r.count() == 2 })
	if f := r.feed.eng.Failed.Load(); f != 0 {
		t.Fatalf("%d ticks failed", f)
	}
}
