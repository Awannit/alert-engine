package marketdata

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDailyDataIsKeptUntilTheNextClose(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		tz   string
		now  time.Time
		want time.Duration
	}{
		{"shortly before the stock close", "America/New_York", time.Date(2026, 12, 11, 15, 0, 0, 0, ny), 80 * time.Minute},
		{"just after it, the candle may be late", "America/New_York", time.Date(2026, 12, 11, 16, 30, 0, 0, ny), settleTTL},
		{"at night, capped", "America/New_York", time.Date(2026, 12, 11, 20, 0, 0, 0, ny), maxDailyTTL},
		{"crypto before midnight UTC", "UTC", time.Date(2026, 12, 11, 22, 0, 0, 0, time.UTC), 2 * time.Hour},
		{"crypto after midnight UTC", "", time.Date(2026, 12, 12, 0, 5, 0, 0, time.UTC), settleTTL},
	} {
		if got := untilStale(c.tz, c.now); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

func TestBackgroundLeavesCreditsForUsers(t *testing.T) {
	lim := NewLimiter(8)
	lim.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 30, 0, time.UTC) }
	for i := range 6 {
		if lim.try(true) != 0 {
			t.Fatalf("background credit %d refused", i+1)
		}
	}
	if lim.try(true) == 0 {
		t.Fatal("background took more than three quarters of the minute")
	}
	for range 2 {
		if lim.try(false) != 0 {
			t.Fatal("a user must still get the remaining quarter")
		}
	}
	if lim.try(false) == 0 {
		t.Fatal("the minute's limit was exceeded")
	}
}

func TestPressReleasesAreCachedWithoutBodies(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		_, _ = w.Write([]byte(`{"status":"ok","press_releases":[
			{"id":"b","datetime":"2026-12-12T10:00:00Z","title":"Second &amp; last","body":"<p>long</p>"},
			{"id":"a","datetime":"2026-12-11T09:00:00+01:00","title":"First","body":"<p>long</p>"},
			{"id":"c","datetime":"not a time","title":"Skipped"}]}`))
	}))
	defer srv.Close()
	c := NewClient(srv.URL, "k", NewLimiter(10))
	for range 3 {
		got, err := c.PressReleases(context.Background(), "AAPL")
		if err != nil || len(got) != 2 || got[0].ID != "b" || got[1].Published.UTC().Hour() != 8 || got[0].Title != "Second & last" {
			t.Fatalf("got %+v, %v", got, err)
		}
	}
	if calls != 1 || c.bytes > 250 {
		t.Fatalf("calls=%d cached bytes=%d: want one call and no article bodies", calls, c.bytes)
	}
}
