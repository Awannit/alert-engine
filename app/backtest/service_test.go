package backtest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
)

// fakeData serves the official public candles (testdata/public_candles.json,
// from the hackathon's evals) as if it were Twelve Data.
type fakeData struct {
	Windows map[string]struct{ From, To string } `json:"windows"`
	Candles map[string][]map[string]any          `json:"candles"`
	Earn    map[string]any                       `json:"earnings"`
}

// DailyCloses returns the window plus the context rows before it, as many
// as asked for, ending at the window's last day.
func (f *fakeData) DailyCloses(_ context.Context, sym string, n int) ([]marketdata.Candle, error) {
	var out []marketdata.Candle
	for _, row := range f.Candles[sym] {
		if row["date"].(string) <= f.Windows[sym].To {
			out = append(out, marketdata.Candle{Date: row["date"].(string), Close: row["close"].(float64)})
		}
	}
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return out, nil
}

func (f *fakeData) DailyIndicator(_ context.Context, ind *rule.Indicator, sym string, _ int) (map[string]float64, error) {
	col := ind.Name + "_" + ind.Params["time_period"]
	out := map[string]float64{}
	for _, row := range f.Candles[sym] {
		if v, ok := row[col].(float64); ok {
			out[row["date"].(string)] = v
		}
	}
	return out, nil
}

func (f *fakeData) Field(_ context.Context, sym, field string) (rule.Value, error) {
	parts := strings.Split(field, ".")
	root, ok := f.Earn[sym]
	if !ok || parts[0] != "earnings" {
		return rule.Value{S: rule.Absent}, nil // e.g. earnings for an ETF
	}
	return marketdata.Resolve(root, parts[0], parts[1:]), nil
}

func load(t *testing.T, name string, v any) {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
}

func TestPublicDailyCases(t *testing.T) {
	var data fakeData
	load(t, "public_candles.json", &data)
	var cases struct {
		Daily, Fundamentals []struct {
			ID       string          `json:"id"`
			Days     int             `json:"days"`
			Rule     json.RawMessage `json:"rule"`
			Expected []struct{ Symbol, Date string }
		}
	}
	load(t, "public_cases.json", &cases)
	svc := NewService(&data, 8)
	for _, c := range append(cases.Daily, cases.Fundamentals...) {
		t.Run(c.ID, func(t *testing.T) {
			r, err := rule.Parse(c.Rule)
			if err != nil {
				t.Fatal(err)
			}
			alerts, err := svc.Run(context.Background(), r, c.Days)
			if err != nil {
				t.Fatal(err)
			}
			var got, want []string
			for _, a := range alerts {
				got = append(got, a.Symbol+" "+a.TriggeredAt)
				if !json.Valid(a.Values) {
					t.Errorf("values not JSON: %s", a.Values)
				}
			}
			for _, e := range c.Expected {
				want = append(want, e.Symbol+" "+e.Date)
			}
			sort.Strings(got)
			sort.Strings(want)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("got %v\nwant %v", got, want)
			}
		})
	}
}

func TestStreamIndicatorIsRejected(t *testing.T) {
	r, err := rule.Parse([]byte(`{"name":"x","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}}`))
	if err != nil {
		t.Fatal(err)
	}
	_, err = NewService(&fakeData{}, 1).Run(context.Background(), r, 30)
	if _, ok := err.(*rule.ValidationError); !ok {
		t.Fatalf("want a validation error, got %v", err)
	}
}
