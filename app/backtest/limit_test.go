package backtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
)

// slowData counts how many symbols are being loaded at the same moment.
type slowData struct {
	fakeData
	now, most atomic.Int32
}

func (s *slowData) DailyCloses(context.Context, string, int) ([]marketdata.Candle, error) {
	n := s.now.Add(1)
	defer s.now.Add(-1)
	for m := s.most.Load(); n > m && !s.most.CompareAndSwap(m, n); m = s.most.Load() {
	}
	time.Sleep(2 * time.Millisecond)
	return nil, nil
}

// ruleOn is a price rule on the given symbols.
func ruleOn(t *testing.T, symbols ...string) *rule.Rule {
	t.Helper()
	r, err := rule.Parse([]byte(`{"name":"x","symbols":["` + strings.Join(symbols, `","`) +
		`"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func numbered(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return out
}

// The API is public and a rule may name a thousand symbols.
func TestBacktestWorksOnFewSymbolsAtOnce(t *testing.T) {
	data := &slowData{}
	if _, err := NewService(data).Run(context.Background(), ruleOn(t, numbered("S", 300)...), 30); err != nil {
		t.Fatal(err)
	}
	if got := data.most.Load(); got > perRequest {
		t.Errorf("held %d symbols at once, limit %d", got, perRequest)
	}
}

// Data is kept only while a shared place is held.
func TestBacktestNeedsASharedPlaceToKeepData(t *testing.T) {
	svc := NewService(&slowData{})
	for range maxLoaded {
		svc.sem <- struct{}{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := svc.Run(ctx, ruleOn(t, "AAPL"), 30); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want a wait for a place, got %v", err)
	}
}

// stuckData does not answer for COLD symbols until released, like a download
// waiting for credits, and fails for BAD.
type stuckData struct {
	fakeData
	release chan struct{}
	asked   atomic.Int32
}

func (s *stuckData) DailyCloses(ctx context.Context, sym string, _ int) ([]marketdata.Candle, error) {
	s.asked.Add(1)
	switch {
	case sym == "BAD":
		return nil, errors.New("no such symbol")
	case strings.HasPrefix(sym, "COLD"):
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	default:
		time.Sleep(2 * time.Millisecond)
	}
	return nil, nil
}

func TestWaitingBacktestsDoNotBlockCachedOnes(t *testing.T) {
	data := &stuckData{release: make(chan struct{})}
	svc := NewService(data)
	var wg sync.WaitGroup
	cold := ruleOn(t, numbered("COLD", perRequest)...)
	for range 2 * maxLoaded / perRequest {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = svc.Run(context.Background(), cold, 30)
		}()
	}
	for data.asked.Load() < maxLoaded {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := svc.Run(ctx, ruleOn(t, "AAPL"), 30); err != nil {
		t.Errorf("a backtest with its data ready waited behind others: %v", err)
	}
	close(data.release)
	wg.Wait()
}

func TestFailedSymbolStopsTheRest(t *testing.T) {
	data := &stuckData{}
	symbols := append([]string{"BAD"}, numbered("S", 300)...)
	_, err := NewService(data).Run(context.Background(), ruleOn(t, symbols...), 30)
	if err == nil || err.Error() != "BAD: no such symbol" {
		t.Fatalf("want the failing symbol's error, got %v", err)
	}
	if got := data.asked.Load(); got > 3*perRequest {
		t.Errorf("asked for %d symbols after one had failed", got)
	}
}
