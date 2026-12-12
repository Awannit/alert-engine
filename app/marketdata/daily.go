package marketdata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Awannit/alert-engine/app/rule"
)

const (
	fundamentalTTL = 12 * time.Hour   // the contract allows fundamentals up to a day old
	maxDailyTTL    = 6 * time.Hour    // picks up corrections to a closed candle
	settleTime     = time.Hour        // after a close the new candle may be late
	settleTTL      = 10 * time.Minute // how often to ask again meanwhile
)

// reserved are query parameters a rule may not set: we set them, or they
// would change the answer's format or the account it is billed to.
var reserved = map[string]bool{"apikey": true, "symbol": true, "interval": true,
	"outputsize": true, "format": true, "timezone": true, "order": true, "dp": true}

// blocked are endpoints that describe our account, not markets.
var blocked = map[string]bool{"api_usage": true}

// Candle is one closed daily candle.
type Candle struct {
	Date  string // YYYY-MM-DD in the exchange's time zone
	Close float64
}

type seriesResponse struct {
	Meta struct {
		ExchangeTimezone string `json:"exchange_timezone"`
	} `json:"meta"`
	Values []json.RawMessage `json:"values"`
}

// DailyCloses returns up to n closed daily candles for symbol, oldest
// first. The candle of the current, unfinished day is dropped.
func (c *Client) DailyCloses(ctx context.Context, symbol string, n int) ([]Candle, error) {
	q := url.Values{"symbol": {symbol}, "interval": {"1day"}, "outputsize": {strconv.Itoa(n + 1)}}
	body, err := c.get(ctx, "/time_series", q, dailyPolicy)
	if err != nil {
		return nil, err
	}
	var resp seriesResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("time_series for %s: unexpected answer: %w", symbol, err)
	}
	today := openDay(resp.Meta.ExchangeTimezone, time.Now())
	out := make([]Candle, 0, len(resp.Values))
	for _, raw := range resp.Values {
		var row struct {
			Datetime string `json:"datetime"`
			Close    string `json:"close"`
		}
		if json.Unmarshal(raw, &row) != nil {
			continue
		}
		date := dateOf(row.Datetime)
		cl, err := strconv.ParseFloat(row.Close, 64)
		if err != nil || date == "" || (today != "" && date >= today) {
			continue
		}
		out = append(out, Candle{Date: date, Close: cl})
	}
	reverse(out) // the API lists newest first
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return out, nil
}

// dailyPolicy keeps a daily series until the next candle can close, so a
// symbol costs a few credits a day however many rules and users read it.
func dailyPolicy(body []byte) ([]byte, time.Duration) {
	var resp seriesResponse
	_ = json.Unmarshal(body, &resp) // the reader of the body reports a bad answer
	return body, untilStale(resp.Meta.ExchangeTimezone, time.Now())
}

// untilStale is how long daily data fetched at now stays current. Candles
// close where openDay says: 16:20 in New York, midnight elsewhere.
func untilStale(tz string, now time.Time) time.Duration {
	loc, err := time.LoadLocation(tz)
	if tz == "" || err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	hour, minute := 0, 0
	if tz == "America/New_York" {
		hour, minute = 16, 20
	}
	last := time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, loc)
	if last.After(local) {
		last = last.AddDate(0, 0, -1)
	}
	if local.Sub(last) < settleTime {
		return settleTTL
	}
	return min(last.AddDate(0, 0, 1).Sub(local), maxDailyTTL)
}

// openDay is the date whose daily candle is still forming at now, in the
// exchange's time zone. US stocks close at 16:00 New York time, so after
// that the day's candle is final; other markets trade until midnight.
func openDay(tz string, now time.Time) string {
	loc, err := time.LoadLocation(tz)
	if tz == "" || err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	if tz == "America/New_York" && local.Hour()*60+local.Minute() >= 16*60+20 {
		return local.AddDate(0, 0, 1).Format(time.DateOnly)
	}
	return local.Format(time.DateOnly)
}

func dateOf(datetime string) string {
	if len(datetime) < len(time.DateOnly) {
		return ""
	}
	return datetime[:len(time.DateOnly)]
}

func reverse[T any](s []T) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

// DailyIndicator returns the indicator's daily values for symbol by date.
// The output is ind.Output, or the first output the API lists.
func (c *Client) DailyIndicator(ctx context.Context, ind *rule.Indicator, symbol string, n int) (map[string]float64, error) {
	if blocked[ind.Name] {
		return nil, &APIError{Code: 400, Message: ind.Name + " is not an indicator"}
	}
	q := url.Values{}
	for k, v := range ind.Params {
		if !reserved[k] {
			q.Set(k, v)
		}
	}
	q.Set("symbol", symbol)
	q.Set("interval", "1day")
	q.Set("outputsize", strconv.Itoa(n+1))
	body, err := c.get(ctx, "/"+ind.Name, q, dailyPolicy)
	if err != nil {
		return nil, err
	}
	var resp seriesResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("%s for %s: unexpected answer: %w", ind.Name, symbol, err)
	}
	out := make(map[string]float64, len(resp.Values))
	for _, raw := range resp.Values {
		keys, vals, err := orderedObject(raw)
		if err != nil {
			continue
		}
		var date, pick string
		for i, k := range keys {
			switch {
			case k == "datetime":
				date = dateOf(vals[i])
			case ind.Output != "" && k == ind.Output, ind.Output == "" && pick == "":
				pick = vals[i]
			}
		}
		if f, err := strconv.ParseFloat(pick, 64); err == nil && date != "" {
			out[date] = f
		}
	}
	if len(out) == 0 && len(resp.Values) > 0 && ind.Output != "" {
		return nil, &APIError{Code: 400, Message: fmt.Sprintf("%s has no output %q", ind.Name, ind.Output)}
	}
	return out, nil
}

// orderedObject decodes a flat JSON object keeping its key order, which a Go
// map would lose. Values are returned as strings.
func orderedObject(raw json.RawMessage) ([]string, []string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, nil, errors.New("not an object")
	}
	var keys, vals []string
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		k, _ := t.(string)
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, nil, err
		}
		keys = append(keys, k)
		vals = append(vals, fmt.Sprint(v))
	}
	return keys, vals, nil
}

// Field returns the current value of a fundamentals field such as
// "earnings.earnings.0.surprise_prc" for symbol. A path the symbol does not
// have, or an endpoint that has no data for it, is Absent.
func (c *Client) Field(ctx context.Context, symbol, field string) (rule.Value, error) {
	parts := strings.Split(field, ".")
	if blocked[parts[0]] {
		return rule.Value{S: rule.Absent}, nil
	}
	body, err := c.get(ctx, "/"+parts[0], url.Values{"symbol": {symbol}}, keepFor(fundamentalTTL))
	var apiErr *APIError
	switch {
	case errors.As(err, &apiErr) && apiErr.Code != 429:
		return rule.Value{S: rule.Absent}, nil
	case err != nil:
		return rule.Value{}, err
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return rule.Value{}, fmt.Errorf("%s for %s: unexpected answer: %w", parts[0], symbol, err)
	}
	return Resolve(root, parts[0], parts[1:]), nil
}

// Resolve walks path from the response root. Array indexes are numbers. If
// the first key is missing but the root has a key named like the endpoint
// (statistics nests its data under "statistics"), it steps into that key.
func Resolve(root any, endpoint string, path []string) rule.Value {
	cur := root
	if len(path) > 0 {
		if _, ok := step(cur, path[0]); !ok {
			if inner, ok := step(cur, endpoint); ok {
				cur = inner
			}
		}
	}
	for _, p := range path {
		next, ok := step(cur, p)
		if !ok {
			return rule.Value{S: rule.Absent}
		}
		cur = next
	}
	switch v := cur.(type) {
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return rule.Num(f)
		}
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			return rule.Num(f)
		}
	case float64:
		return rule.Num(v)
	}
	return rule.Value{S: rule.Absent}
}

func step(cur any, key string) (any, bool) {
	switch v := cur.(type) {
	case map[string]any:
		next, ok := v[key]
		return next, ok && next != nil
	case []any:
		i, err := strconv.Atoi(key)
		if err != nil || i < 0 || i >= len(v) {
			return nil, false
		}
		return v[i], v[i] != nil
	}
	return nil, false
}
