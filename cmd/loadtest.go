package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"
)

type loadOptions struct {
	url                            string
	users, rules, symbols, senders int
	batch                          int
	duration, ramp                 time.Duration
	pid                            int
}

func init() {
	var o loadOptions
	c := &cobra.Command{
		Use:   "loadtest",
		Short: "Drive a TEST engine with many users and concurrent tick senders, and check no alert is lost or repeated",
		Long: "Creates rules on EVAL: symbols, sends ticks from concurrent senders while other\n" +
			"users create, list and delete rules, then compares the alerts with the exact\n" +
			"expected count. Never point it at a production database: it adds thousands of rules.",
		RunE: func(cmd *cobra.Command, _ []string) error { return loadtest(cmd.Context(), o) },
	}
	f := c.Flags()
	f.StringVar(&o.url, "url", "http://127.0.0.1:18090", "engine to test")
	f.IntVar(&o.users, "users", 100, "virtual users doing create, list, delete and alert polls")
	f.IntVar(&o.rules, "rules", 5000, "rules to create before the load starts")
	f.IntVar(&o.symbols, "symbols", 500, "EVAL: symbols")
	f.IntVar(&o.senders, "senders", 200, "concurrent tick senders, each owning its own symbols")
	f.IntVar(&o.batch, "batch", 20, "ticks per request")
	f.DurationVar(&o.duration, "duration", 30*time.Second, "how long to send load")
	f.IntVar(&o.pid, "pid", 0, "engine process id, to sample its CPU and memory")
	f.DurationVar(&o.ramp, "ramp", 0, "spread the start of the users over this time")
	root.AddCommand(c)
}

// stats collects the latency and outcome of one kind of request.
type stats struct {
	mu      sync.Mutex
	latency []time.Duration
	failed  map[string]int
}

func (s *stats) add(d time.Duration, fail string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latency = append(s.latency, d)
	if fail != "" {
		if s.failed == nil {
			s.failed = map[string]int{}
		}
		s.failed[fail]++
	}
}

func (s *stats) report(name string, over time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.latency)
	if n == 0 {
		return
	}
	slices.Sort(s.latency)
	at := func(p float64) float64 { return float64(s.latency[int(p*float64(n-1))].Microseconds()) / 1000 }
	errs := 0
	for _, c := range s.failed {
		errs += c
	}
	fmt.Printf("  %-14s n=%-7d %7.0f/s  p50 %8.1f ms  p95 %8.1f ms  p99 %8.1f ms  max %8.1f ms  errors %d %v\n",
		name, n, float64(n)/over.Seconds(), at(0.5), at(0.95), at(0.99), at(1), errs, s.failed)
}

type loader struct {
	o      loadOptions
	http   *http.Client
	run    string // unique per run, so symbols and users never collide
	create stats
	list   stats
	alerts stats
	del    stats
	ticks  stats
}

func (l *loader) call(ctx context.Context, s *stats, method, path string, body any) ([]byte, int) {
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, l.o.url+path, r)
	if err != nil {
		return nil, 0
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	start := time.Now()
	resp, err := l.http.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			msg := err.Error()
			s.add(time.Since(start), "transport: "+msg[strings.LastIndex(msg, ": ")+2:])
		}
		return nil, 0
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	fail := ""
	switch {
	case err != nil:
		fail = "read"
	case resp.StatusCode >= 300:
		fail = fmt.Sprint(resp.StatusCode)
	}
	s.add(time.Since(start), fail)
	return out, resp.StatusCode
}

func (l *loader) symbol(i int) string { return fmt.Sprintf("EVAL:LT%s-%d", l.run, i) }

func (l *loader) newRule(user string, symbol string, kind int) (string, map[string]any) {
	price := map[string]any{"price": map[string]any{}}
	cond := map[string]any{"left": price, "op": "crosses_above", "right": map[string]any{"value": 90 + rand.IntN(20)}}
	switch kind % 3 {
	case 1:
		cond = map[string]any{"left": price, "op": "lt", "right": map[string]any{"value": 85 + rand.IntN(30)}}
	case 2:
		cond = map[string]any{"left": price, "op": "gt", "right": map[string]any{"indicator": map[string]any{
			"name": "sma", "interval": "1min", "time_period": 5}}}
	}
	return "/users/" + user + "/rules", map[string]any{"name": "load", "symbols": []string{symbol}, "condition": cond}
}

func loadtest(ctx context.Context, o loadOptions) error {
	o.url = strings.TrimRight(o.url, "/")
	l := &loader{o: o, run: fmt.Sprintf("%d", time.Now().Unix()%1_000_000),
		http: &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{
			MaxIdleConns: 2000, MaxIdleConnsPerHost: 2000}}}
	if _, status := l.call(ctx, &stats{}, "GET", "/healthz", nil); status != 200 {
		return fmt.Errorf("engine at %s is not healthy", o.url)
	}
	fmt.Printf("run %s: %d users, %d rules, %d symbols, %d senders, %d ticks per request, %s\n",
		l.run, o.users, o.rules, o.symbols, o.senders, o.batch, o.duration)

	// One check rule per symbol: price > 100. Its alerts must equal the
	// number of times the sent price went from not above 100 to above it.
	checkUser := "check" + l.run
	setup := time.Now()
	parallelDo(64, o.symbols, func(i int) {
		l.call(ctx, &l.create, "POST", "/users/"+checkUser+"/rules", map[string]any{"name": "check",
			"symbols":   []string{l.symbol(i)},
			"condition": map[string]any{"left": map[string]any{"price": map[string]any{}}, "op": "gt", "right": map[string]any{"value": 100}}})
	})
	parallelDo(64, max(o.rules-o.symbols, 0), func(i int) {
		path, body := l.newRule(fmt.Sprintf("bulk%s-%d", l.run, i%max(o.users, 1)), l.symbol(i%o.symbols), i)
		l.call(ctx, &l.create, "POST", path, body)
	})
	setupTime := time.Since(setup)
	fmt.Printf("setup: %d rules in %s\n", o.rules, setupTime.Round(time.Millisecond))
	l.create.report("create(setup)", setupTime)
	l.create = stats{}

	stopSampling := sampleProcess(ctx, o.pid)

	lctx, cancel := context.WithTimeout(ctx, o.duration)
	defer cancel()
	var wg sync.WaitGroup
	var sent atomic.Int64
	// Per symbol; each sender writes only its own symbols' entries.
	expected := make([]int, o.symbols)
	unknown := make([]bool, o.symbols) // a request failed: the server may or may not have applied it
	start := time.Now()
	base := time.Now().UTC()
	senders := min(o.senders, o.symbols)
	for s := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var mine []int
			for i := s; i < o.symbols; i += senders {
				mine = append(mine, i)
			}
			above := make([]bool, len(mine))
			for n := 0; lctx.Err() == nil; {
				ticks := make([]map[string]any, o.batch)
				next := slices.Clone(above)
				rises := make([]int, len(mine))
				touched := make([]bool, len(mine))
				for j := range ticks {
					k := n % len(mine)
					price := 90 + rand.Float64()*20
					if price > 100 && !next[k] {
						rises[k]++
					}
					next[k], touched[k] = price > 100, true
					ticks[j] = map[string]any{"symbol": l.symbol(mine[k]), "price": price,
						"timestamp": base.Add(time.Duration(n) * 10 * time.Millisecond).Format(time.RFC3339Nano)}
					n++
				}
				// Not cancelled with the load: every request must finish, so
				// the expected count stays exact.
				if _, status := l.call(ctx, &l.ticks, "POST", "/eval/ticks", map[string]any{"ticks": ticks}); status != 200 {
					for k, i := range mine {
						unknown[i] = unknown[i] || touched[k]
					}
					return
				}
				above = next
				sent.Add(int64(len(ticks)))
				for k, i := range mine {
					expected[i] += rises[k]
				}
			}
		}()
	}
	for u := range o.users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			user := fmt.Sprintf("u%s-%d", l.run, u)
			since := time.Now().UTC()
			if o.ramp > 0 {
				select {
				case <-lctx.Done():
				case <-time.After(rand.N(o.ramp)):
				}
			}
			for lctx.Err() == nil {
				path, body := l.newRule(user, l.symbol(rand.IntN(o.symbols)), rand.IntN(3))
				out, status := l.call(ctx, &l.create, "POST", path, body)
				l.call(ctx, &l.list, "GET", path, nil)
				now := time.Now().UTC()
				l.call(ctx, &l.alerts, "GET", "/users/"+user+"/alerts?since="+since.Format(time.RFC3339), nil)
				since = now.Add(-time.Second)
				var created struct {
					RuleID string `json:"rule_id"`
				}
				if status == 201 && json.Unmarshal(out, &created) == nil {
					l.call(ctx, &l.del, "DELETE", path+"/"+created.RuleID, nil)
				}
				select {
				case <-lctx.Done():
				case <-time.After(time.Duration(200+rand.IntN(600)) * time.Millisecond):
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	usage := stopSampling()

	fmt.Printf("\nload for %s: %d ticks accepted (%.0f ticks/s)\n", elapsed.Round(time.Millisecond),
		sent.Load(), float64(sent.Load())/elapsed.Seconds())
	l.ticks.report("eval/ticks", elapsed)
	l.create.report("create", elapsed)
	l.list.report("list rules", elapsed)
	l.alerts.report("poll alerts", elapsed)
	l.del.report("delete", elapsed)
	if usage != "" {
		fmt.Printf("\nprocess%s\n", usage)
	}
	if m, status := l.call(ctx, &stats{}, "GET", "/metrics", nil); status == 200 {
		fmt.Printf("metrics: %s\n", m)
	}

	out, status := l.call(ctx, &stats{}, "GET", "/users/"+checkUser+"/alerts", nil)
	var got struct {
		Alerts []struct {
			AlertID, Symbol string
			RuleID          string `json:"rule_id"`
			TriggeredAt     string `json:"triggered_at"`
		}
	}
	if status != 200 || json.Unmarshal(out, &got) != nil {
		return fmt.Errorf("could not read the check alerts (status %d)", status)
	}
	seen := map[string]bool{}
	bySymbol := map[string]int{}
	duplicates := 0
	for _, a := range got.Alerts {
		key := a.RuleID + "|" + a.Symbol + "|" + a.TriggeredAt
		if seen[key] {
			duplicates++
		}
		seen[key] = true
		bySymbol[a.Symbol]++
	}
	want, have, wrong, skipped := 0, 0, 0, 0
	for i := range o.symbols {
		if unknown[i] {
			skipped++
			continue
		}
		n := bySymbol[l.symbol(i)]
		want, have = want+expected[i], have+n
		if n != expected[i] {
			wrong++
		}
	}
	fmt.Printf("\ncorrectness: %d symbols compared (%d set aside after a failed request): expected %d alerts, got %d, "+
		"%d symbols differ, %d duplicates\n", o.symbols-skipped, skipped, want, have, wrong, duplicates)
	if wrong > 0 || duplicates > 0 || skipped > o.symbols/2 {
		return fmt.Errorf("correctness check failed")
	}
	fmt.Println("correctness: PASS")
	return nil
}

func parallelDo(workers, n int, fn func(int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

// sampleProcess watches a process until the returned function is called,
// which describes its peak CPU and memory. pid 0 watches nothing.
func sampleProcess(ctx context.Context, pid int) func() string {
	if pid <= 0 {
		return func() string { return "" }
	}
	ctx, cancel := context.WithCancel(ctx)
	var peakCPU, peakRSS, firstRSS float64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			var cpu, rss float64
			out, err := exec.CommandContext(ctx, "ps", "-o", "%cpu=,rss=", "-p", fmt.Sprint(pid)).Output()
			if err == nil {
				if _, err := fmt.Sscan(string(out), &cpu, &rss); err == nil {
					if firstRSS == 0 {
						firstRSS = rss
					}
					peakCPU, peakRSS = max(peakCPU, cpu), max(peakRSS, rss)
				}
			}
			time.Sleep(500 * time.Millisecond)
		}
	}()
	return func() string {
		cancel()
		<-done
		return fmt.Sprintf(": peak CPU %.0f%%, memory %.0f MB at start, %.0f MB peak", peakCPU, firstRSS/1024, peakRSS/1024)
	}
}
