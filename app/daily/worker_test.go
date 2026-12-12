package daily

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Awannit/alert-engine/app/alert"
	"github.com/Awannit/alert-engine/app/backtest"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/store"
)

// market answers with whatever the test sets.
type market struct {
	mu    sync.Mutex
	truth rule.Truth
	news  []marketdata.Release
}

func (m *market) Latest(context.Context, *rule.Rule, string) (backtest.Point, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return backtest.Point{Date: "2026-12-11", Truth: m.truth, Values: `{"price":1}`}, nil
}

func (m *market) PressReleases(context.Context, string) ([]marketdata.Release, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.news, nil
}

type setup struct {
	t     *testing.T
	path  string
	db    *store.Store
	close func() // safe to call twice
	rules *rule.Service
	index *rule.Index
	m     *market
	w     *Worker
}

// start opens the database and loads its rules, as a process start does.
func start(t *testing.T, path string, m *market) *setup {
	t.Helper()
	db, err := store.Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	closeDB := sync.OnceFunc(func() { _ = db.Close() })
	t.Cleanup(closeDB)
	index := rule.NewIndex()
	rules := rule.NewService(db, index, 10)
	if _, err := rules.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	w := NewWorker(db, index, m, m, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return &setup{t, path, db, closeDB, rules, index, m, w}
}

func (s *setup) create(body string) *rule.Rule {
	s.t.Helper()
	r, err := s.rules.Create("u", []byte(body))
	if err != nil {
		s.t.Fatal(err)
	}
	return r
}

func (s *setup) pass() []alert.Alert {
	s.t.Helper()
	s.w.evaluate(context.Background(), s.index.Daily())
	got, err := alert.NewRepository(s.db).Since(context.Background(), "u", 0)
	if err != nil {
		s.t.Fatal(err)
	}
	return got
}

const dailyRule = `{"name":"d","symbols":["AAPL","EVAL:X"],"condition":{"left":{"price":{}},"op":"gt",
	"right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}}`

func TestDailyRuleFiresAgainOnlyAfterFalse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	s := start(t, path, &market{truth: rule.True})
	s.create(dailyRule)
	for range 3 {
		if got := s.pass(); len(got) != 1 || got[0].Symbol != "AAPL" || got[0].TriggeredAt != "2026-12-11T00:00:00.000Z" {
			t.Fatalf("got %+v, want one alert for AAPL on the candle's date", got)
		}
	}
	s.m.truth = rule.Unknown // data missing: nothing changes
	s.pass()
	s.m.truth = rule.True
	if n := len(s.pass()); n != 1 {
		t.Fatalf("%d alerts after a gap in data, want 1", n)
	}
	s.close()

	again := start(t, path, &market{truth: rule.True})
	if n := len(again.pass()); n != 1 {
		t.Fatalf("%d alerts after a restart, want 1", n)
	}
	again.m.truth = rule.False
	again.pass()
	again.m.truth = rule.True
	if n := len(again.pass()); n != 2 {
		t.Fatalf("%d alerts after false then true, want 2", n)
	}
}

func TestNewsRuleFiresOncePerRelease(t *testing.T) {
	now := time.Now()
	old := marketdata.Release{ID: "old", Title: "Apple dividend last week", Published: now.Add(-7 * 24 * time.Hour)}
	one := marketdata.Release{ID: "one", Title: "Apple raises its DIVIDEND", Published: now.Add(-time.Hour)}
	other := marketdata.Release{ID: "other", Title: "Apple opens a shop", Published: now.Add(-time.Minute)}
	path := filepath.Join(t.TempDir(), "db")
	m := &market{news: []marketdata.Release{other, one, old}} // newest first, like the API
	s := start(t, path, m)
	s.create(`{"name":"all","symbols":["AAPL"],"condition":{"news":{}}}`)
	s.create(`{"name":"dividends","symbols":["AAPL"],"condition":{"news":{"contains":"dividend"}}}`)
	s.pass()
	got := s.pass()
	if len(got) != 3 { // "all": one and other; "dividends": one
		t.Fatalf("%d alerts, want 3: %+v", len(got), got)
	}
	s.close()

	m.news = append([]marketdata.Release{{ID: "two", Title: "Dividend date", Published: now}}, m.news...)
	again := start(t, path, m)
	again.pass()
	if n := len(again.pass()); n != 5 {
		t.Fatalf("%d alerts after a restart and one new release, want 5", n)
	}
}

func TestDeletedRuleStaysQuiet(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "db"), &market{truth: rule.True})
	r := s.create(dailyRule)
	if ok, err := s.rules.Delete("u", r.ID); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if n := len(s.pass()); n != 0 {
		t.Fatalf("%d alerts from a deleted rule", n)
	}
}

func TestNewRulesDoNotWaitForTheNextPass(t *testing.T) {
	s := start(t, filepath.Join(t.TempDir(), "db"), &market{truth: rule.True})
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.w.Run(ctx); close(done) }()
	defer func() { stop(); <-done }()
	time.Sleep(100 * time.Millisecond) // the first pass, over no rules, is over
	s.create(dailyRule)
	for range 100 {
		if s.w.Fired.Load() == 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no alert within two seconds of creating the rule")
}
