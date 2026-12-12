package feed

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Awannit/alert-engine/app/engine"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/twelvedata/twelvedata-go/twelvedata/ws"
)

const (
	heartbeatEvery = 10 * time.Second
	pingEvery      = 10 * time.Second
	pingTimeout    = 5 * time.Second
	connectTimeout = 10 * time.Second
	warmWait       = 5 * time.Second // longest a symbol's ticks wait for its history
	eventBuffer    = 1 << 16
)

var errStalled = errors.New("no price or heartbeat from Twelve Data: connection is stalled")

// Options configure the live feed.
type Options struct {
	APIKey       string
	URL          string // "" uses the SDK's default
	MaxSymbols   int    // Twelve Data's WebSocket symbol limit
	Workers      int
	StallTimeout time.Duration
	History      History // nil: indicators warm up from ticks only
}

// Feed keeps one WebSocket connection to Twelve Data alive, subscribes to the
// symbols that rules need and passes their prices to the engine.
type Feed struct {
	opt     Options
	rules   *rule.Index
	eng     *engine.Engine
	log     *slog.Logger
	disp    *dispatcher
	history History
	kick    chan struct{} // new subscriptions: warm them up now

	mu        sync.RWMutex
	subs      map[string]time.Time // subscribed symbol -> idle since (zero: in use)
	refused   map[string]bool      // symbols Twelve Data would not subscribe
	streaming map[string]bool      // confirmed on this connection: ticks are flowing to us

	warmWait time.Duration

	connected atomic.Bool
	lastData  atomic.Int64 // unix nanoseconds of the last price or heartbeat

	prices   atomic.Int64
	sessions atomic.Int64
	stalls   atomic.Int64
	sdkDrops atomic.Int64
	warmed   atomic.Int64
}

// New returns a feed. Call Run to start it.
func New(opt Options, rules *rule.Index, eng *engine.Engine, log *slog.Logger) *Feed {
	return &Feed{opt: opt, rules: rules, eng: eng, log: log,
		subs: map[string]time.Time{}, refused: map[string]bool{}, streaming: map[string]bool{}, warmWait: warmWait,
		disp: newDispatcher(eng, opt.Workers), history: opt.History, kick: make(chan struct{}, 1)}
}

// Run connects and reconnects until ctx is cancelled.
func (f *Feed) Run(ctx context.Context) {
	defer f.disp.stop()
	if f.history != nil {
		warmed := make(chan struct{})
		go func() {
			defer close(warmed)
			f.warmUp(ctx)
		}()
		defer func() { <-warmed }()
	}
	fails := 0
	for ctx.Err() == nil {
		started := time.Now()
		err := f.session(ctx)
		f.connected.Store(false)
		f.disp.markGap() // prices are missed until the next connection
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > 30*time.Second {
			fails = 0
		}
		delay := min(time.Second<<min(fails, 3), 5*time.Second)
		fails++
		f.log.Warn("live feed down, reconnecting", "err", f.redact(err), "in", delay.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// session runs one SDK client until it has to be rebuilt. The SDK reconnects
// by itself after a dropped connection; this covers what it does not: a
// failed first connect, a fatal error and a silently stalled socket.
func (f *Feed) session(ctx context.Context) error {
	client, err := ws.NewClient(ws.Options{
		APIKey: f.opt.APIKey, URL: f.opt.URL,
		HeartbeatInterval: heartbeatEvery, PingInterval: pingEvery, PingTimeout: pingTimeout,
		Reconnect: ws.ReconnectOptions{InitialDelay: time.Second, MaxDelay: 5 * time.Second,
			MaxAttempts: -1, BackoffFactor: 2},
		EventBuffer: eventBuffer,
	})
	if err != nil {
		return err
	}
	defer client.Disconnect()
	f.sessions.Add(1)
	f.forgetStreaming()
	if all := f.symbols(); len(all) > 0 {
		_ = client.Subscribe(all) // not connected yet: the SDK sends it on connect
	}
	f.reconcile(client)
	cctx, cancel := context.WithTimeout(ctx, connectTimeout)
	err = client.Connect(cctx)
	cancel()
	if err != nil {
		return err
	}
	f.connected.Store(true)
	f.touch()
	f.disp.markGap()
	f.log.Info("live feed connected")

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var dropped uint64
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-client.Prices():
			f.price(ev)
		case ev := <-client.SubscribeStatuses():
			f.status(ev)
		case <-client.Heartbeats():
			f.touch()
		case err := <-client.Errors():
			var auth *ws.AuthError
			if errors.As(err, &auth) {
				return err // fatal for this client: build a new one
			}
			f.log.Warn("live feed", "err", f.redact(err))
		case <-client.Reconnecting():
			f.connected.Store(false)
			f.forgetStreaming()
		case <-client.Reconnected():
			f.connected.Store(true)
			f.disp.markGap()
			f.touch()
			f.log.Info("live feed reconnected")
		case <-tick.C:
			f.reconcile(client)
			if time.Since(time.Unix(0, f.lastData.Load())) > f.opt.StallTimeout {
				f.stalls.Add(1)
				return errStalled
			}
			if d := uint64(client.Stats().DroppedPrices); d > dropped {
				f.sdkDrops.Add(int64(d - dropped))
				dropped = d
				f.disp.markGap()
			}
		}
	}
}

func (f *Feed) touch() { f.lastData.Store(time.Now().UnixNano()) }

func (f *Feed) price(ev ws.PriceEvent) {
	f.touch()
	sym := f.subscribedName(ev.Symbol, ev.Exchange)
	if sym == "" || ev.Price <= 0 {
		return
	}
	// The feed's timestamp is the start of the market minute, not the moment
	// of the event: it picks the candle, and our clock stamps the arrival.
	at := time.Now().UnixMicro()
	ts := ev.Timestamp * 1_000_000
	if ts <= 0 {
		ts = at
	}
	f.prices.Add(1)
	f.confirm(sym)
	f.disp.push(engine.Tick{Symbol: sym, Price: ev.Price, TS: ts, At: at})
}

// subscribedName maps a price event to the symbol rules use, which may carry
// an exchange suffix such as AAPL:NASDAQ.
func (f *Feed) subscribedName(symbol, exchange string) string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s := rule.NormalizeSymbol(symbol)
	if _, ok := f.subs[s]; ok {
		return s
	}
	if exchange != "" {
		q := rule.NormalizeSymbol(symbol + ":" + exchange)
		if _, ok := f.subs[q]; ok {
			return q
		}
	}
	return ""
}

// confirm records that a symbol's prices are now being sent to us. Only then
// is its history fetched, so nothing can fall between the two.
func (f *Feed) confirm(sym string) {
	f.mu.RLock()
	known := f.streaming[sym]
	f.mu.RUnlock()
	if known {
		return
	}
	f.mu.Lock()
	f.streaming[sym] = true
	f.mu.Unlock()
	f.warmNow()
}

func (f *Feed) forgetStreaming() {
	f.mu.Lock()
	clear(f.streaming)
	f.mu.Unlock()
}

func (f *Feed) isStreaming(sym string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.streaming[sym]
}

func (f *Feed) status(ev ws.SubscribeStatusEvent) {
	for _, s := range ev.Success {
		if sym := f.subscribedName(s.Symbol, s.Exchange); sym != "" {
			f.confirm(sym)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range ev.Success {
		delete(f.refused, rule.NormalizeSymbol(s.Symbol))
	}
	for _, s := range ev.Fails {
		f.refused[rule.NormalizeSymbol(s.Symbol)] = true
		f.log.Warn("Twelve Data refused a symbol", "symbol", s.Symbol)
	}
}

// reconcile subscribes to new symbols and, only when the symbol limit is
// reached, drops the longest-idle ones.
func (f *Feed) reconcile(client *ws.Client) {
	now := time.Now()
	add, remove := f.plan(f.rules.Demand(), now)
	if len(remove) > 0 {
		if err := client.Unsubscribe(remove); err != nil {
			f.log.Warn("unsubscribe", "err", f.redact(err))
		}
		for _, s := range remove {
			f.eng.Forget(s)
		}
	}
	// Held before subscribing, so that no tick is processed too early.
	for _, s := range add {
		if f.awaitsHistory(s) {
			f.disp.hold(s, now.Add(f.warmWait))
		}
	}
	// Stop holding when time is up, or when a price rule has appeared.
	for s, until := range f.disp.held() {
		if now.After(until) || !f.awaitsHistory(s) {
			f.disp.release(s)
		}
	}
	if len(add) > 0 {
		if err := client.Subscribe(add); err != nil {
			f.log.Warn("subscribe", "err", f.redact(err)) // the SDK resends on reconnect
		}
		f.log.Info("subscribing", "symbols", len(add))
	}
}

// awaitsHistory reports a symbol whose rules all need indicators and lack
// history. Such a symbol's ticks can wait; a price rule must never wait.
func (f *Feed) awaitsHistory(sym string) bool {
	if f.history == nil || !rule.ValidSymbol(sym) {
		return false
	}
	rules := f.rules.ForSymbol(sym)
	for _, r := range rules {
		if len(historyNeeded([]*rule.Rule{r})) == 0 {
			return false // a price rule: it must not wait
		}
	}
	need := historyNeeded(rules)
	intervals := make([]string, 0, len(need))
	for iv := range need {
		intervals = append(intervals, iv)
	}
	missing, err := f.eng.Missing(sym, intervals)
	return err == nil && len(missing) > 0
}

// warmNow asks the warm-up loop to look for missing history at once.
func (f *Feed) warmNow() {
	select {
	case f.kick <- struct{}{}:
	default:
	}
}

// plan updates the subscribed set for the current demand and returns the
// symbols to subscribe and unsubscribe.
func (f *Feed) plan(demand map[string]int, now time.Time) (add, remove []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for s, idle := range f.subs {
		switch {
		case demand[s] > 0:
			f.subs[s] = time.Time{}
		case idle.IsZero():
			f.subs[s] = now
		}
	}
	for s := range demand {
		if _, ok := f.subs[s]; !ok && rule.ValidSymbol(s) {
			add = append(add, s)
		}
	}
	slices.Sort(add)
	if over := len(f.subs) + len(add) - f.opt.MaxSymbols; over > 0 {
		var idle []string
		for s, since := range f.subs {
			if !since.IsZero() {
				idle = append(idle, s)
			}
		}
		slices.SortFunc(idle, func(a, b string) int { return f.subs[a].Compare(f.subs[b]) })
		remove = idle[:min(over, len(idle))]
		for _, s := range remove {
			delete(f.subs, s)
			delete(f.refused, s)
			delete(f.streaming, s)
		}
		add = add[:min(len(add), max(f.opt.MaxSymbols-len(f.subs), 0))]
	}
	for _, s := range add {
		f.subs[s] = time.Time{}
	}
	return add, remove
}

func (f *Feed) symbols() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]string, 0, len(f.subs))
	for s := range f.subs {
		out = append(out, s)
	}
	return out
}

// redact keeps the API key out of logs, whatever an error message contains.
func (f *Feed) redact(err error) string {
	if err == nil {
		return ""
	}
	if f.opt.APIKey == "" {
		return err.Error()
	}
	return strings.ReplaceAll(err.Error(), f.opt.APIKey, "[key]")
}

// Stats reports the feed's health for /metrics.
func (f *Feed) Stats() map[string]any {
	f.mu.RLock()
	refused := make([]string, 0, len(f.refused))
	for s := range f.refused {
		refused = append(refused, s)
	}
	n := len(f.subs)
	f.mu.RUnlock()
	slices.Sort(refused)
	age := -1.0
	if last := f.lastData.Load(); last > 0 {
		age = time.Since(time.Unix(0, last)).Seconds()
	}
	return map[string]any{
		"connected": f.connected.Load(), "subscribed": n, "refused": refused,
		"prices": f.prices.Load(), "seconds_since_data": age,
		"sessions": f.sessions.Load(), "stall_rebuilds": f.stalls.Load(),
		"queue_depth": f.disp.depth(), "queue_dropped": f.disp.Dropped.Load(), "sdk_dropped": f.sdkDrops.Load(),
		"histories_loaded": f.warmed.Load(),
	}
}
