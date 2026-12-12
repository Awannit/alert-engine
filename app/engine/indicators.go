package engine

import (
	"math"

	"github.com/Awannit/alert-engine/app/rule"
)

// calc is an incremental indicator: it is fed one closed candle at a time and
// never recomputes from scratch. Formulas follow Twelve Data's defaults.
type calc interface {
	add(closePrice float64)
	value(output int) (float64, bool)
}

func newCalc(ind *rule.Indicator) calc {
	switch ind.Name {
	case "sma":
		return newSMA(ind.Period)
	case "ema":
		return newEMA(ind.Period)
	case "rsi":
		return &rsiCalc{n: ind.Period}
	case "roc":
		return &rocCalc{n: ind.Period, buf: make([]float64, ind.Period+1)}
	case "macd":
		return &macdCalc{fast: newEMA(ind.Fast), slow: newEMA(ind.Slow), signal: newEMA(ind.Signal)}
	case "bbands":
		return &bbandsCalc{n: ind.Period, k: ind.SD, buf: make([]float64, ind.Period)}
	}
	return nil
}

// smaCalc keeps a running sum over a ring buffer.
type smaCalc struct {
	n, count, pos int
	buf           []float64
	sum           float64
}

func newSMA(n int) *smaCalc { return &smaCalc{n: n, buf: make([]float64, n)} }

func (s *smaCalc) add(x float64) {
	if s.count < s.n {
		s.buf[s.count] = x
		s.count++
		s.sum += x
		return
	}
	s.sum += x - s.buf[s.pos]
	s.buf[s.pos] = x
	s.pos = (s.pos + 1) % s.n
}

func (s *smaCalc) value(int) (float64, bool) {
	if s.count < s.n {
		return 0, false
	}
	return s.sum / float64(s.n), true
}

// emaCalc is seeded with the SMA of the first n closes, then smoothed with
// alpha = 2/(n+1).
type emaCalc struct {
	n, count int
	alpha    float64
	sum, v   float64
}

func newEMA(n int) *emaCalc { return &emaCalc{n: n, alpha: 2 / float64(n+1)} }

func (e *emaCalc) add(x float64) {
	e.count++
	switch {
	case e.count < e.n:
		e.sum += x
	case e.count == e.n:
		e.sum += x
		e.v = e.sum / float64(e.n)
	default:
		e.v = e.alpha*x + (1-e.alpha)*e.v
	}
}

func (e *emaCalc) value(int) (float64, bool) { return e.v, e.count >= e.n }

// rsiCalc uses Wilder's smoothing, seeded with the plain average of the
// first n gains and losses. It needs n+1 closes.
type rsiCalc struct {
	n, count   int
	prev       float64
	has        bool
	gain, loss float64
	avgG, avgL float64
}

func (r *rsiCalc) add(x float64) {
	if !r.has {
		r.prev, r.has = x, true
		return
	}
	d := x - r.prev
	r.prev = x
	g, l := math.Max(d, 0), math.Max(-d, 0)
	r.count++
	n := float64(r.n)
	switch {
	case r.count < r.n:
		r.gain += g
		r.loss += l
	case r.count == r.n:
		r.avgG, r.avgL = (r.gain+g)/n, (r.loss+l)/n
	default:
		r.avgG = (r.avgG*(n-1) + g) / n
		r.avgL = (r.avgL*(n-1) + l) / n
	}
}

func (r *rsiCalc) value(int) (float64, bool) {
	if r.count < r.n {
		return 0, false
	}
	if r.avgL == 0 {
		if r.avgG == 0 {
			return 50, true
		}
		return 100, true
	}
	return 100 - 100/(1+r.avgG/r.avgL), true
}

// rocCalc is the percentage change over n candles. It needs n+1 closes.
type rocCalc struct {
	n, count, pos int
	buf           []float64
}

func (r *rocCalc) add(x float64) {
	r.buf[r.pos] = x
	r.pos = (r.pos + 1) % len(r.buf)
	r.count++
}

func (r *rocCalc) value(int) (float64, bool) {
	if r.count < r.n+1 {
		return 0, false
	}
	oldest := r.buf[r.pos] // the slot about to be overwritten is n closes back
	latest := r.buf[(r.pos+len(r.buf)-1)%len(r.buf)]
	if oldest == 0 {
		return 0, false
	}
	return (latest - oldest) / oldest * 100, true
}

// macdCalc: macd = EMA(fast) - EMA(slow); signal = EMA(signal) of macd;
// hist = macd - signal. Outputs in the API's order: macd, macd_signal, macd_hist.
type macdCalc struct {
	fast, slow, signal *emaCalc
	m                  float64
	hasM               bool
}

func (m *macdCalc) add(x float64) {
	m.fast.add(x)
	m.slow.add(x)
	f, okF := m.fast.value(0)
	s, okS := m.slow.value(0)
	if okF && okS {
		m.m, m.hasM = f-s, true
		m.signal.add(m.m)
	}
}

func (m *macdCalc) value(out int) (float64, bool) {
	if !m.hasM {
		return 0, false
	}
	if out == 0 {
		return m.m, true
	}
	sig, ok := m.signal.value(0)
	if !ok {
		return 0, false
	}
	if out == 1 {
		return sig, true
	}
	return m.m - sig, true
}

// bbandsCalc: middle = SMA(n), bands = middle ± k * population stddev.
// Outputs in the API's order: upper_band, middle_band, lower_band.
type bbandsCalc struct {
	n, count, pos int
	k             float64
	buf           []float64
}

func (b *bbandsCalc) add(x float64) {
	b.buf[b.pos] = x
	b.pos = (b.pos + 1) % b.n
	if b.count < b.n {
		b.count++
	}
}

func (b *bbandsCalc) value(out int) (float64, bool) {
	if b.count < b.n {
		return 0, false
	}
	var sum float64
	for _, v := range b.buf {
		sum += v
	}
	mean := sum / float64(b.n)
	if out == 1 {
		return mean, true
	}
	var sq float64
	for _, v := range b.buf {
		sq += (v - mean) * (v - mean)
	}
	sd := math.Sqrt(sq / float64(b.n))
	if out == 0 {
		return mean + b.k*sd, true
	}
	return mean - b.k*sd, true
}
