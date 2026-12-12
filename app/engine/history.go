package engine

// Candle is one closed candle downloaded from the API.
type Candle struct {
	Start int64 // microseconds since the Unix epoch
	Close float64
}

// Missing names the intervals of a live symbol that have no history yet.
// Each value is passed back to AddHistory, which ignores it if the candles
// were reset in the meantime.
func (e *Engine) Missing(sym string, intervals []string) (map[string]int, error) {
	st, err := e.lock(sym)
	if err != nil {
		return nil, err
	}
	defer st.mu.Unlock()
	out := map[string]int{}
	for _, iv := range intervals {
		if s := st.seriesFor(iv); s != nil && !s.warm && !st.eval {
			out[iv] = s.epoch
		}
	}
	return out, nil
}

// AddHistory merges candles downloaded from the API (closed, oldest first)
// into a live symbol: the API's candles cover the time before the first
// candle built from ticks, the engine's own candles everything after.
func (e *Engine) AddHistory(sym, interval string, epoch int, now int64, candles []Candle) error {
	st, err := e.lock(sym)
	if err != nil {
		return err
	}
	defer st.mu.Unlock()
	s := st.seriesFor(interval)
	if s == nil || s.warm || s.epoch != epoch || st.eval {
		return nil
	}
	s.merge(now, candles)
	return nil
}

// reset drops the candles after a gap.
func (s *series) reset() {
	s.closed, s.open, s.begun, s.warm, s.closedNow = nil, false, false, false, false
	s.inds = map[string]*indicator{}
	s.epoch++
}

func (s *series) merge(now int64, candles []Candle) {
	if n := len(candles); n > 0 {
		offset := candles[n-1].Start % s.dur
		if offset != s.offset {
			// Ticks were bucketed on the wrong grid: drop those candles.
			s.closed, s.open, s.begun = nil, false, false
			s.offset = offset
		}
	}
	cutoff := s.bucket(now)
	if s.begun {
		cutoff = s.first
	}
	merged := make([]candle, 0, len(candles)+len(s.closed))
	for _, c := range candles {
		if c.Start < cutoff {
			// The API's close counts as the candle's last minute.
			merged = append(merged, candle{start: c.Start, at: c.Start + s.dur - minute, close: c.Close})
		}
	}
	s.closed = append(merged, s.closed...)
	if len(s.closed) > s.maxKeep {
		s.closed = s.closed[len(s.closed)-s.maxKeep:]
	}
	s.inds = map[string]*indicator{} // recreated from the full history on use
	s.warm = true
}
