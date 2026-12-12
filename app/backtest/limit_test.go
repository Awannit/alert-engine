package backtest

import (
	"context"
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

// The API is public: one backtest of many symbols, or many backtests, must not
// hold every symbol's data in memory at once.
func TestBacktestBoundsSymbolsInMemory(t *testing.T) {
	symbols := make([]string, 300)
	for i := range symbols {
		symbols[i] = fmt.Sprintf(`"S%d"`, i)
	}
	r, err := rule.Parse([]byte(`{"name":"x","symbols":[` + strings.Join(symbols, ",") +
		`],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ requests, limit int }{{1, perRequest}, {20, maxLoaded}} {
		data := &slowData{}
		svc := NewService(data)
		var wg sync.WaitGroup
		for range tc.requests {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := svc.Run(context.Background(), r, 30); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if got := int(data.most.Load()); got > tc.limit {
			t.Errorf("%d requests held %d symbols at once, limit %d", tc.requests, got, tc.limit)
		}
	}
}
