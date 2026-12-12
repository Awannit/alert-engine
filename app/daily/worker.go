// Package daily runs the rules that ticks do not: daily rules, judged on the
// last closed candle, and news rules, which fire once per press release.
package daily

import (
	"cmp"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Awannit/alert-engine/app/backtest"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/store"
)

const (
	passEvery = 15 * time.Second // a pass over cached data spends no credits
	parallel  = 16
	freshFor  = 24 * time.Hour // releases this old when a rule is made still count
)

// News is where news rules read press releases.
type News interface {
	PressReleases(ctx context.Context, symbol string) ([]marketdata.Release, error)
}

// Judge judges a daily rule on the latest closed candle of a symbol.
type Judge interface {
	Latest(ctx context.Context, r *rule.Rule, symbol string) (backtest.Point, error)
}

// Worker evaluates daily and news rules and saves their alerts. Market data
// is cached and credits are limited by the client behind News and Judge, so a
// pass may visit every pair as often as it likes.
type Worker struct {
	repo  *Repository
	rules *rule.Index
	judge Judge
	news  News
	log   *slog.Logger

	Fired  atomic.Int64
	Errors atomic.Int64
	PassMS atomic.Int64 // how long the last pass over all rules took
}

// NewWorker wires a worker.
func NewWorker(db *store.Store, rules *rule.Index, judge Judge, news News, log *slog.Logger) *Worker {
	return &Worker{repo: NewRepository(db), rules: rules, judge: judge, news: news, log: log}
}

// Run evaluates until ctx is done: every rule once per pass, and a new rule
// as soon as it is created, so it does not wait behind a long pass.
func (w *Worker) Run(ctx context.Context) {
	ctx = marketdata.Background(ctx)
	added := make(chan *rule.Rule, 1024)
	w.rules.OnDailyRule(func(r *rule.Rule) {
		select {
		case added <- r:
		default: // the next pass picks it up
		}
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case r := <-added:
				w.evaluate(ctx, []*rule.Rule{r})
			}
		}
	}()
	defer wg.Wait()
	for {
		start := time.Now()
		w.evaluate(ctx, w.rules.Daily())
		w.PassMS.Store(time.Since(start).Milliseconds())
		select {
		case <-ctx.Done():
			return
		case <-time.After(passEvery):
		}
	}
}

type pair struct {
	rule   *rule.Rule
	symbol string
}

// pairs lists what to judge. News is time-sensitive and goes first; after
// that, newer rules go first. EVAL: symbols have no market data.
func pairs(rules []*rule.Rule) []pair {
	slices.SortFunc(rules, func(a, b *rule.Rule) int {
		an, bn := a.Cond.News != nil, b.Cond.News != nil
		if an != bn {
			if an {
				return -1
			}
			return 1
		}
		return cmp.Compare(b.ID, a.ID)
	})
	var out []pair
	for _, r := range rules {
		for _, s := range r.Symbols {
			if !rule.IsEval(s) {
				out = append(out, pair{r, s})
			}
		}
	}
	return out
}

func (w *Worker) evaluate(ctx context.Context, rules []*rule.Rule) {
	slots := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, p := range pairs(rules) {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			judge := w.candle
			if p.rule.Cond.News != nil {
				judge = w.releases
			}
			// An error leaves the saved state alone; the next pass tries again.
			if err := judge(ctx, p); err != nil && ctx.Err() == nil {
				w.Errors.Add(1)
				w.log.Debug("daily rule", "rule_id", p.rule.ID, "symbol", p.symbol, "err", err)
			}
		}()
	}
}

// candle fires a daily rule when the last closed candle makes it true, and
// again only after a candle on which it was false.
func (w *Worker) candle(ctx context.Context, p pair) error {
	point, err := w.judge.Latest(ctx, p.rule, p.symbol)
	if err != nil || point.Truth == rule.Unknown {
		return err
	}
	state := store.PairFalse
	if point.Truth == rule.True {
		state = store.PairTrue
	}
	if was, err := w.repo.State(ctx, p.rule.ID, p.symbol); err != nil || was == state {
		return err
	}
	day, err := time.Parse(time.DateOnly, point.Date)
	if err != nil {
		return err
	}
	at := store.Times{Triggered: day.UnixMicro(), Source: day.UnixMicro()}
	fired, err := w.repo.Transition(p.rule.ID, p.symbol, state, at, point.Values)
	if fired {
		w.Fired.Add(1)
	}
	return err
}

// releases fires once for every fresh press release the rule has not seen.
func (w *Worker) releases(ctx context.Context, p pair) error {
	items, err := w.news.PressReleases(ctx, p.symbol)
	if err != nil {
		return err
	}
	since := time.UnixMicro(p.rule.CreatedAt).Add(-freshFor)
	for _, item := range slices.Backward(items) { // oldest first
		if item.Published.Before(since) || !p.rule.Cond.News.Matches(item.Title) {
			continue
		}
		seen, err := w.repo.Seen(ctx, p.rule.ID, p.symbol, item.ID)
		if err != nil {
			return err
		}
		if seen {
			continue
		}
		values, err := json.Marshal(map[string]string{"news_id": item.ID, "title": item.Title,
			"published_at": item.Published.UTC().Format(time.RFC3339)})
		if err != nil {
			return err
		}
		at := store.Times{Triggered: item.Published.UnixMicro(), Source: item.Published.UnixMicro()}
		fired, err := w.repo.Announce(p.rule.ID, p.symbol, item.ID, at, string(values))
		if err != nil {
			return err
		}
		if fired {
			w.Fired.Add(1)
		}
	}
	return nil
}
