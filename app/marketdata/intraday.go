package marketdata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// History is fetched once per symbol and after gaps; a longer cache would
// serve a stale forming candle.
const intradayTTL = time.Second

// Bar is one intraday candle.
type Bar struct {
	Start time.Time // UTC start of the candle
	Close float64
}

// Intraday returns up to n candles of symbol, oldest first. The last one may
// still be forming; the engine decides what to do with it.
func (c *Client) Intraday(ctx context.Context, symbol, interval string, n int) ([]Bar, error) {
	q := url.Values{"symbol": {symbol}, "interval": {interval},
		"outputsize": {strconv.Itoa(n)}, "timezone": {"UTC"}}
	body, err := c.get(ctx, "/time_series", q, keepFor(intradayTTL))
	if err != nil {
		return nil, err
	}
	var resp struct {
		Values []struct {
			Datetime string `json:"datetime"`
			Close    string `json:"close"`
		} `json:"values"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("time_series for %s: unexpected answer: %w", symbol, err)
	}
	out := make([]Bar, 0, len(resp.Values))
	for _, v := range resp.Values {
		start, err1 := time.ParseInLocation(time.DateTime, v.Datetime, time.UTC)
		cl, err2 := strconv.ParseFloat(v.Close, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		out = append(out, Bar{Start: start, Close: cl})
	}
	reverse(out) // the API lists newest first
	return out, nil
}
