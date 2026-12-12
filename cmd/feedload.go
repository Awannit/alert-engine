package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
)

type feedLoadOptions struct {
	url, listen          string
	symbols, rules, rate int
	duration, burstEvery time.Duration
	burst, trigger       float64
	seed                 uint64
	pid                  int
}

func init() {
	var o feedLoadOptions
	c := &cobra.Command{
		Use:   "feedload",
		Short: "Play Twelve Data's WebSocket to a TEST engine at a chosen rate and check what comes out",
		Long: "Serves a synthetic price feed, creates rules, floods the engine and then checks that\n" +
			"every tick is accounted for and no alert is repeated or invented. Start the engine with\n" +
			"a fresh database and FEED_ENABLED=true, TWELVEDATA_API_KEY=fake,\n" +
			"TWELVEDATA_WS_URL=ws://<listen> and TWELVEDATA_REST_URL=http://<listen>.",
		RunE: func(cmd *cobra.Command, _ []string) error { return feedload(cmd.Context(), o) },
	}
	f := c.Flags()
	f.StringVar(&o.url, "url", "http://127.0.0.1:18091", "engine to test")
	f.StringVar(&o.listen, "listen", "127.0.0.1:18095", "address of the synthetic feed")
	f.IntVar(&o.symbols, "symbols", 500, "symbols")
	f.IntVar(&o.rules, "rules", 5000, "rules in total, spread over the symbols")
	f.IntVar(&o.rate, "rate", 2000, "ticks per second")
	f.DurationVar(&o.duration, "duration", 20*time.Second, "how long to send")
	f.Float64Var(&o.burst, "burst", 1, "multiply the rate by this during bursts")
	f.DurationVar(&o.burstEvery, "burst-every", 5*time.Second, "a one-second burst starts this often")
	f.Float64Var(&o.trigger, "trigger", 0.05, "share of ticks that cross the alert threshold")
	f.Uint64Var(&o.seed, "seed", 1, "seed of the price sequence")
	f.IntVar(&o.pid, "pid", 0, "engine process id, to sample its CPU and memory")
	root.AddCommand(c)
}

// fakeFeed is a minimal Twelve Data price WebSocket.
type fakeFeed struct {
	mu   sync.Mutex // guards writes: a connection allows one writer
	conn *websocket.Conn
	subs map[string]bool
}

func (s *fakeFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !websocket.IsWebSocketUpgrade(r) {
		http.NotFound(w, r) // no history here
		return
	}
	conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.conn, s.subs = conn, map[string]bool{}
	s.mu.Unlock()
	for {
		var msg struct {
			Action string
			Params struct{ Symbols string }
		}
		if err := conn.ReadJSON(&msg); err != nil {
			return
		}
		s.mu.Lock()
		switch msg.Action {
		case "heartbeat":
			_ = conn.WriteJSON(map[string]any{"event": "heartbeat", "status": "ok"})
		case "subscribe":
			var ok []map[string]string
			for _, sym := range strings.Split(msg.Params.Symbols, ",") {
				s.subs[sym] = true
				ok = append(ok, map[string]string{"symbol": sym})
			}
			_ = conn.WriteJSON(map[string]any{"event": "subscribe-status", "status": "ok", "success": ok})
		}
		s.mu.Unlock()
	}
}

func (s *fakeFeed) subscribed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subs)
}

func (s *fakeFeed) price(symbol string, price float64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == nil {
		return errors.New("the engine is not connected")
	}
	return s.conn.WriteMessage(websocket.TextMessage, fmt.Appendf(nil,
		`{"event":"price","symbol":%q,"price":%.4f,"timestamp":%d}`, symbol, price, time.Now().Unix()))
}

type latencySummary struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

// engineMetrics is the part of GET /metrics the check needs.
type engineMetrics struct {
	Goroutines int
	HeapMB     float64 `json:"heap_mb"`
	Engine     struct {
		Applied     int64          `json:"ticks_applied"`
		Failed      int64          `json:"ticks_failed"`
		Corrections int64          `json:"late_corrections"`
		Ignored     int64          `json:"late_ignored"`
		Detect      latencySummary `json:"detect_latency"`
		Batch       latencySummary `json:"tick_batch_latency"`
		Commit      latencySummary `json:"db_commit"`
		WriteWait   latencySummary `json:"db_write_wait"`
		Feed        struct {
			Received     int64 `json:"prices"`
			QueueDepth   int64 `json:"queue_depth"`
			QueueDropped int64 `json:"queue_dropped"`
			SDKDropped   int64 `json:"sdk_dropped"`
			Sessions     int64
		}
	}
}

// handled counts the ticks whose fate the engine has recorded.
func (m engineMetrics) handled() int64 {
	e := m.Engine
	return e.Applied + e.Failed + e.Corrections + e.Ignored + e.Feed.QueueDropped + e.Feed.SDKDropped
}

func (l *loader) metrics(ctx context.Context) (engineMetrics, error) {
	var m engineMetrics
	out, status := l.call(ctx, &stats{}, "GET", "/metrics", nil)
	if status != 200 {
		return m, fmt.Errorf("GET /metrics: status %d", status)
	}
	return m, json.Unmarshal(out, &m)
}

// settle waits until the engine has recorded the fate of want ticks.
func (l *loader) settle(ctx context.Context, want int64) (engineMetrics, error) {
	last, since := int64(-1), time.Now()
	for {
		m, err := l.metrics(ctx)
		if err != nil {
			return m, err
		}
		if h := m.handled(); h >= want && m.Engine.Feed.QueueDepth == 0 {
			return m, nil
		} else if h != last {
			last, since = h, time.Now()
		} else if time.Since(since) > 15*time.Second {
			return m, fmt.Errorf("stuck: %d of %d ticks accounted for, queue %d", h, want, m.Engine.Feed.QueueDepth)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

const probePrice = 109.5 // the sent prices never reach it

func feedload(ctx context.Context, o feedLoadOptions) error {
	o.url = strings.TrimRight(o.url, "/")
	run := time.Now().Unix() % 1_000_000
	l := &loader{o: loadOptions{url: o.url}, http: &http.Client{Timeout: 2 * time.Minute,
		Transport: &http.Transport{MaxIdleConnsPerHost: 64}}}

	feed := &fakeFeed{}
	ln, err := net.Listen("tcp", o.listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: feed, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	symbols := make([]string, o.symbols)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("S%dN%d/USD", run, i)
	}
	rng := rand.New(rand.NewPCG(o.seed, 0))
	price := map[string]any{"price": map[string]any{}}
	rule := func(user, symbol, op string, value float64) {
		l.call(ctx, &l.create, "POST", "/users/"+user+"/rules", map[string]any{"name": "feed load",
			"symbols": []string{symbol}, "condition": map[string]any{"left": price, "op": op, "right": map[string]any{"value": value}}})
	}
	checkUser := fmt.Sprintf("check%d", run)
	parallelDo(64, o.symbols, func(i int) { rule(checkUser, symbols[i], "gt", 100) })
	ops := []string{"lt", "crosses_above", "crosses_below"}
	bulk := max(o.rules-o.symbols, 0)
	thresholds := make([]float64, bulk)
	for i := range thresholds {
		thresholds[i] = 90 + rng.Float64()*20
	}
	parallelDo(64, bulk, func(i int) {
		rule(fmt.Sprintf("bulk%d-%d", run, i%100), symbols[i%o.symbols], ops[i%len(ops)], thresholds[i])
	})
	if n := len(l.create.failed); n > 0 {
		return fmt.Errorf("creating rules failed: %v", l.create.failed)
	}
	for start := time.Now(); feed.subscribed() < o.symbols; time.Sleep(100 * time.Millisecond) {
		if time.Since(start) > time.Minute {
			return fmt.Errorf("the engine subscribed %d of %d symbols: is it connected to ws://%s?", feed.subscribed(), o.symbols, o.listen)
		}
	}
	before, err := l.metrics(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("run %d: %d symbols, %d rules, %d ticks/s for %s, burst x%g, trigger %g, seed %d\n",
		run, o.symbols, o.rules, o.rate, o.duration, o.burst, o.trigger, o.seed)

	stop := sampleProcess(ctx, o.pid)
	above := make([]bool, o.symbols)
	rises := make([][]time.Time, o.symbols) // when each rising price was sent
	sent := int64(0)
	start := time.Now()
	for due, last := 0.0, start; time.Since(start) < o.duration && ctx.Err() == nil; {
		time.Sleep(2 * time.Millisecond)
		now := time.Now()
		rate := float64(o.rate)
		if o.burst > 1 && now.Sub(start)%o.burstEvery < time.Second {
			rate *= o.burst
		}
		due += rate * now.Sub(last).Seconds()
		last = now
		for ; sent < int64(due) && time.Since(start) < o.duration; sent++ {
			k := rng.IntN(o.symbols)
			flip := rng.Float64() < o.trigger
			if flip {
				above[k] = !above[k]
			}
			p := 90 + rng.Float64()*9
			if above[k] {
				p += 11
			}
			if flip && above[k] {
				rises[k] = append(rises[k], time.Now())
			}
			if err := feed.price(symbols[k], p); err != nil {
				return fmt.Errorf("send: %w", err)
			}
		}
	}
	sendTime := time.Since(start)
	m, err := l.settle(ctx, before.handled()+sent)
	if err != nil {
		return err
	}
	drain := time.Since(start) - sendTime

	// Recovery: after the load, one fall and one rise per symbol must give
	// exactly one more alert each.
	probeStart := time.Now()
	for i, p := range []float64{90, probePrice} {
		for _, s := range symbols {
			if err := feed.price(s, p); err != nil {
				return err
			}
		}
		if m, err = l.settle(ctx, before.handled()+sent+int64((i+1)*o.symbols)); err != nil {
			return err
		}
	}
	probeTime := time.Since(probeStart)
	usage := stop()

	e, f := m.Engine, m.Engine.Feed
	total := sent + int64(2*o.symbols)
	applied := e.Applied - before.Engine.Applied
	queueDropped := f.QueueDropped - before.Engine.Feed.QueueDropped
	sdkDropped := f.SDKDropped - before.Engine.Feed.SDKDropped
	failed := e.Failed - before.Engine.Failed
	late := e.Corrections - before.Engine.Corrections + e.Ignored - before.Engine.Ignored
	fmt.Printf("sent %d ticks in %s (%.0f/s), then drained in %s\n", sent, sendTime.Round(time.Millisecond),
		float64(sent)/sendTime.Seconds(), drain.Round(time.Millisecond))
	fmt.Printf("of %d with the probe: applied %d, dropped at a full queue %d, dropped by the SDK %d, failed %d, late %d, unaccounted %d\n",
		total, applied, queueDropped, sdkDropped, failed, late, total-applied-queueDropped-sdkDropped-failed-late)

	var got struct {
		Alerts []struct {
			Symbol      string
			TriggeredAt string    `json:"triggered_at"`
			DetectedAt  time.Time `json:"detected_at"`
			Values      struct{ Price float64 }
		}
	}
	out, status := l.call(ctx, &stats{}, "GET", "/users/"+checkUser+"/alerts", nil)
	if status != 200 || json.Unmarshal(out, &got) != nil {
		return fmt.Errorf("could not read the check alerts (status %d)", status)
	}
	lossless := queueDropped+sdkDropped+failed == 0
	count := map[string]int{}
	probed := map[string]bool{}
	seen := map[string]bool{}
	index := make(map[string]int, o.symbols)
	for i, s := range symbols {
		index[s] = i
	}
	var latency []time.Duration
	duplicates := 0
	for _, a := range got.Alerts {
		// triggered_at is shown to the millisecond, so two real firings can
		// share it; the price tells them apart.
		key := fmt.Sprintf("%s|%s|%g", a.Symbol, a.TriggeredAt, a.Values.Price)
		if seen[key] {
			duplicates++
		}
		seen[key] = true
		if n, k := count[a.Symbol], index[a.Symbol]; lossless && n < len(rises[k]) {
			latency = append(latency, a.DetectedAt.Sub(rises[k][n]))
		}
		count[a.Symbol]++
		probed[a.Symbol] = probed[a.Symbol] || a.Values.Price == probePrice
	}
	want, wrong, unrecovered := 0, 0, 0
	for i, s := range symbols {
		expected := len(rises[i]) + 1
		want += expected
		if count[s] > expected || (lossless && count[s] != expected) {
			wrong++
		}
		if !probed[s] {
			unrecovered++
		}
	}
	bound := "exactly"
	if !lossless {
		bound = "at most"
	}
	fmt.Printf("alerts: got %d, expected %s %d; %d symbols wrong, %d duplicates, %d symbols without their probe alert (probe took %s)\n",
		len(got.Alerts), bound, want, wrong, duplicates, unrecovered, probeTime.Round(time.Millisecond))
	if len(latency) > 0 {
		slices.Sort(latency)
		at := func(p float64) time.Duration { return latency[int(p*float64(len(latency)-1))].Round(time.Millisecond) }
		fmt.Printf("send to detected_at: p50 %s, p95 %s, p99 %s, max %s\n", at(0.5), at(0.95), at(0.99), at(1))
	}
	fmt.Printf("engine: arrival to detected %+v\n        batch to commit     %+v\n        commit              %+v\n        wait for writer     %+v\n",
		e.Detect, e.Batch, e.Commit, e.WriteWait)
	fmt.Printf("engine: %d goroutines, heap %.0f MB%s\n", m.Goroutines, m.HeapMB, usage)
	if wrong+duplicates+unrecovered > 0 || failed > 0 || total != applied+queueDropped+sdkDropped+failed+late {
		return errors.New("correctness check failed")
	}
	fmt.Println("correctness: PASS")
	return nil
}
