package marketdata

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Awannit/alert-engine/app/rule"
)

func TestWaitsForNextMinuteAfter429(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.RawQuery, "apikey") || r.Header.Get("Authorization") != "apikey secret" {
			t.Error("the key must travel only in the Authorization header")
		}
		if calls.Add(1) == 1 {
			_, _ = w.Write([]byte(`{"status":"error","code":429,"message":"out of credits"}`))
			return
		}
		_, _ = w.Write([]byte(`{"statistics":{"valuations_metrics":{"trailing_pe":31.5}}}`))
	}))
	defer srv.Close()
	lim := NewLimiter(10)
	// A clock that starts just before a minute boundary, so the wait is short.
	base, began := time.Date(2026, 12, 12, 12, 0, 59, 700e6, time.UTC), time.Now()
	lim.now = func() time.Time { return base.Add(time.Since(began)) }

	v, err := NewClient(srv.URL, "secret", lim).Field(context.Background(), "AAPL", "statistics.valuations_metrics.trailing_pe")
	if err != nil || v != rule.Num(31.5) {
		t.Fatalf("v=%+v err=%v", v, err)
	}
	if calls.Load() != 2 || time.Since(began) < 300*time.Millisecond {
		t.Fatalf("calls=%d after %s: want one retry in the next minute", calls.Load(), time.Since(began))
	}
}

func TestMergesIdenticalRequests(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		time.Sleep(100 * time.Millisecond)
		_, _ = w.Write([]byte(`{"meta":{},"values":[{"datetime":"2026-12-10","close":"2"},{"datetime":"2026-12-09","close":"1"}]}`))
	}))
	defer srv.Close()
	c := NewClient(srv.URL, "k", NewLimiter(100))
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := c.DailyCloses(context.Background(), "AAPL", 2)
			if err != nil || len(got) != 2 || got[0].Close != 1 {
				t.Errorf("got %v %v, want oldest first", got, err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("%d upstream calls, want 1", calls.Load())
	}
}

func TestMissingPathIsAbsent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"error","code":404,"message":"no earnings for this symbol"}`))
	}))
	defer srv.Close()
	v, err := NewClient(srv.URL, "k", NewLimiter(10)).Field(context.Background(), "SPY", "earnings.earnings.0.surprise_prc")
	if err != nil || v.S != rule.Absent {
		t.Fatalf("v=%+v err=%v, want absent", v, err)
	}
}

func TestLimiterSpendsAtMostTheBudget(t *testing.T) {
	lim := NewLimiter(5)
	lim.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 30, 0, time.UTC) } // time stands still
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var granted atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if lim.Reserve(ctx) == nil {
				granted.Add(1)
			}
		}()
	}
	wg.Wait()
	if granted.Load() != 5 {
		t.Fatalf("%d calls granted in one minute, want 5", granted.Load())
	}
}
