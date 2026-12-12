package marketdata

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/url"
	"time"
)

// newsTTL is how often one symbol is asked for press releases.
const newsTTL = 5 * time.Minute

// Release is one press release.
type Release struct {
	ID        string
	Title     string
	Published time.Time
}

type releaseRow struct {
	ID       string `json:"id"`
	Datetime string `json:"datetime"`
	Title    string `json:"title"`
}

type releaseResponse struct {
	PressReleases []releaseRow `json:"press_releases"`
}

// PressReleases returns a symbol's latest press releases, newest first.
func (c *Client) PressReleases(ctx context.Context, symbol string) ([]Release, error) {
	q := url.Values{"symbol": {symbol}, "outputsize": {"10"}} // the API's largest page
	body, err := c.get(ctx, "/press_releases", q, newsPolicy)
	if err != nil {
		return nil, err
	}
	var resp releaseResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("press_releases for %s: unexpected answer: %w", symbol, err)
	}
	out := make([]Release, 0, len(resp.PressReleases))
	for _, r := range resp.PressReleases {
		at, err := time.Parse(time.RFC3339, r.Datetime)
		if err != nil || r.ID == "" {
			continue
		}
		out = append(out, Release{ID: r.ID, Title: html.UnescapeString(r.Title), Published: at})
	}
	return out, nil
}

// newsPolicy drops the article bodies before caching: they are a hundred
// times the size of what a rule reads.
func newsPolicy(body []byte) ([]byte, time.Duration) {
	var resp releaseResponse
	if json.Unmarshal(body, &resp) != nil {
		return body, newsTTL
	}
	slim, err := json.Marshal(resp)
	if err != nil {
		return body, newsTTL
	}
	return slim, newsTTL
}
