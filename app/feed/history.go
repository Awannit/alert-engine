package feed

import (
	"context"
	"time"

	"github.com/Awannit/alert-engine/app/engine"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
)

const (
	minHistory = 500 // candles fetched, so smoothed indicators match the API
	maxHistory = 5000
	fetchers   = 4
	retryAfter = 30 * time.Second
)

// History downloads candles, to warm up indicators on live symbols. Without
// it, live indicator rules never become ready.
type History interface {
	Intraday(ctx context.Context, symbol, interval string, n int) ([]marketdata.Bar, error)
}

type job struct{ symbol, interval string }

// warmUp fetches candle history for every subscribed symbol whose rules use
// indicators, and again after a gap. Price-only rules never wait for it.
func (f *Feed) warmUp(ctx context.Context) {
	slots := make(chan struct{}, fetchers)
	done := make(chan job, fetchers)
	busy := map[job]bool{}
	notBefore := map[job]time.Time{}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-done:
			delete(busy, j)
			continue
		case <-tick.C:
		case <-f.kick: // a subscription was just confirmed
		}
		for sym := range f.rules.Demand() {
			if !f.isStreaming(sym) {
				continue // until ticks flow, a download could miss some
			}
			need := historyNeeded(f.rules.ForSymbol(sym))
			if len(need) == 0 {
				continue
			}
			intervals := make([]string, 0, len(need))
			for iv := range need {
				intervals = append(intervals, iv)
			}
			missing, err := f.eng.Missing(sym, intervals)
			if err != nil {
				f.log.Warn("warm-up", "symbol", sym, "err", err)
				continue
			}
			for iv, epoch := range missing {
				j := job{sym, iv}
				if busy[j] || time.Now().Before(notBefore[j]) {
					continue
				}
				select {
				case slots <- struct{}{}:
				default:
					continue // all fetchers busy: try again next second
				}
				busy[j] = true
				notBefore[j] = time.Now().Add(retryAfter) // applies only if it fails
				go func(n, epoch int) {
					f.fetch(ctx, j, epoch, n)
					<-slots
					done <- j
				}(need[iv], epoch)
			}
		}
	}
}

func (f *Feed) fetch(ctx context.Context, j job, epoch, n int) {
	bars, err := f.history.Intraday(ctx, j.symbol, j.interval, n)
	if err != nil {
		f.log.Warn("warm-up", "symbol", j.symbol, "interval", j.interval, "err", f.redact(err))
		return
	}
	candles := make([]engine.Candle, len(bars))
	for i, b := range bars {
		candles[i] = engine.Candle{Start: b.Start.UnixMicro(), Close: b.Close}
	}
	if err := f.eng.AddHistory(j.symbol, j.interval, epoch, candles); err != nil {
		f.log.Warn("warm-up", "symbol", j.symbol, "err", err)
		return
	}
	f.warmed.Add(1)
	if !f.awaitsHistory(j.symbol) {
		f.disp.release(j.symbol)
	}
}

// historyNeeded returns, for each interval the rules compute indicators on,
// how many candles to fetch.
func historyNeeded(rules []*rule.Rule) map[string]int {
	out := map[string]int{}
	for _, r := range rules {
		r.Cond.Walk(func(o *rule.Operand) {
			if o.Kind != rule.KindIndicator || o.Ind.Interval == rule.Interval1Day {
				return
			}
			n := 4 * max(o.Ind.Period, o.Ind.Slow+o.Ind.Signal)
			out[o.Ind.Interval] = min(maxHistory, max(minHistory, n, out[o.Ind.Interval]))
		})
	}
	return out
}
