package engine

import (
	"time"

	"github.com/Awannit/alert-engine/app/rule"
)

var intervalDur = map[string]int64{
	rule.Interval1Min: int64(time.Minute / time.Microsecond),
	rule.Interval5Min: int64(5 * time.Minute / time.Microsecond),
	rule.Interval1H:   int64(time.Hour / time.Microsecond),
}

const minute = int64(time.Minute / time.Microsecond)

// candle is a closed candle. at is the market minute whose price is its
// close, so a late event knows whether it may replace it.
type candle struct {
	start, at int64
	close     float64
}

// series builds candles of one interval from ticks. A candle closes when the
// first tick of a later interval arrives; only closed candles feed indicators.
// An interval without ticks has no candle.
type series struct {
	interval  string
	dur       int64
	maxKeep   int
	closed    []candle // closed candles, oldest first (bounded)
	open      bool
	openStart int64
	openAt    int64 // market time of the latest tick in the open candle
	openClose float64
	closedNow bool // a candle closed on the tick being processed
	inds      map[string]*indicator

	// Live symbols only: history merged from the API (see history.go).
	offset int64 // candle grid offset from the epoch, e.g. 30 min for US stock hours
	first  int64 // start of the first candle built from ticks, if started
	warm   bool  // history has been merged
	epoch  int   // rises on every reset, so a stale download is discarded
	begun  bool  // first is set
}

func newSeries(interval string, maxKeep int) *series {
	return &series{interval: interval, dur: intervalDur[interval], maxKeep: maxKeep, inds: map[string]*indicator{}}
}

func (s *series) bucket(ts int64) int64 {
	d := ts - s.offset
	b := d / s.dur * s.dur
	if d < 0 && d%s.dur != 0 {
		b -= s.dur
	}
	return b + s.offset
}

// add feeds one tick. It reports the candle that closed, if any.
func (s *series) add(ts int64, price float64) (start int64, closePrice float64, closed bool) {
	s.closedNow = false
	b := s.bucket(ts)
	if !s.open {
		s.open, s.openStart, s.openAt, s.openClose = true, b, ts, price
		if !s.begun {
			s.begun, s.first = true, b
		}
		return 0, 0, false
	}
	if b < s.openStart {
		return 0, 0, false // older than the forming candle taken from the API
	}
	if b > s.openStart {
		start, closePrice = s.openStart, s.openClose
		s.push(candle{start: start, at: s.openAt, close: closePrice})
		s.closedNow = true
		s.openStart, s.openAt, s.openClose = b, ts, price
		return start, closePrice, true
	}
	s.openAt, s.openClose = ts, price
	return 0, 0, false
}

func (s *series) push(c candle) {
	s.closed = append(s.closed, c)
	if len(s.closed) > s.maxKeep+s.maxKeep/4 {
		s.closed = append(s.closed[:0], s.closed[len(s.closed)-s.maxKeep:]...)
	}
	for _, ind := range s.inds {
		ind.feed(c.close)
	}
}

// correct applies a late price of an earlier market minute to the closed
// candle it belongs to, and recalculates the indicators. It does nothing if
// that candle is still open or a later minute already set its close, and it
// never creates a candle. It reports whether a close changed.
func (s *series) correct(ts int64, price float64) bool {
	b := s.bucket(ts)
	if s.open && b >= s.openStart {
		return false
	}
	for i := len(s.closed) - 1; i >= 0 && s.closed[i].start >= b; i-- {
		c := &s.closed[i]
		if c.start != b {
			continue
		}
		if ts/minute < c.at/minute || c.close == price {
			return false
		}
		c.at, c.close = ts, price
		s.inds = map[string]*indicator{} // recreated from the candles on next use
		return true
	}
	return false
}

// indicator returns the shared calculation for ind, creating it from the
// candle history on first use.
func (s *series) indicator(ind *rule.Indicator) *indicator {
	if x, ok := s.inds[ind.Key]; ok {
		return x
	}
	x := &indicator{c: newCalc(ind), out: ind.OutputIndex}
	for _, c := range s.closed {
		x.feed(c.close)
	}
	s.inds[ind.Key] = x
	return x
}

// indicator remembers its value before the latest closed candle, which is
// the "previous tick" value for crossings on the tick that closed it.
type indicator struct {
	c         calc
	out       int
	cur, prev rule.Value
}

func (x *indicator) feed(c float64) {
	x.prev = x.cur
	x.c.add(c)
	v, ok := x.c.value(x.out)
	x.cur = rule.Value{V: v}
	if ok {
		x.cur.S = rule.Known
	}
}
