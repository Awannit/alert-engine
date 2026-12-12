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

// series builds candles of one interval from ticks. A candle closes when the
// first tick of a later interval arrives; only closed candles feed indicators.
type series struct {
	interval  string
	dur       int64
	maxKeep   int
	closes    []float64 // closed candle closes, oldest first (bounded)
	open      bool
	openStart int64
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
		s.open, s.openStart, s.openClose = true, b, price
		if !s.begun {
			s.begun, s.first = true, b
		}
		return 0, 0, false
	}
	if b > s.openStart {
		start, closePrice = s.openStart, s.openClose
		s.pushClose(closePrice)
		s.closedNow = true
		s.openStart, s.openClose = b, price
		return start, closePrice, true
	}
	s.openClose = price
	return 0, 0, false
}

func (s *series) pushClose(c float64) {
	s.closes = append(s.closes, c)
	if len(s.closes) > s.maxKeep+s.maxKeep/4 {
		s.closes = append(s.closes[:0], s.closes[len(s.closes)-s.maxKeep:]...)
	}
	for _, ind := range s.inds {
		ind.feed(c)
	}
}

// indicator returns the shared calculation for ind, creating it from the
// candle history on first use.
func (s *series) indicator(ind *rule.Indicator) *indicator {
	if x, ok := s.inds[ind.Key]; ok {
		return x
	}
	x := &indicator{c: newCalc(ind), out: ind.OutputIndex}
	for _, c := range s.closes {
		x.feed(c)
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
