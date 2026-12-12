package marketdata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxBody    = 8 << 20          // a 5,000-candle daily series is under 1 MB
	maxCache   = 100000           // entries: thousands of symbols, a few series each
	maxBytes   = 256 << 20        // cached bytes
	errorTTL   = time.Minute      // an account or plan problem may be fixed soon
	noDataTTL  = 15 * time.Minute // "no such symbol or data" rarely changes
	fetchLimit = 5 * time.Minute  // includes waiting for credits
)

// APIError is an error answer from Twelve Data for this request, such as an
// unknown symbol or a field the symbol does not have. It is not retried.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("Twelve Data error %d: %s", e.Code, e.Message) }

// Client calls the Twelve Data REST API. The API key travels in a header,
// never in a URL, so it cannot leak into logs.
type Client struct {
	base string
	key  string
	http *http.Client
	lim  *Limiter

	mu    sync.Mutex
	cache map[string]entry
	bytes int // total size of cached bodies
	calls map[string]*call

	Requests    atomic.Int64 // calls sent to the API (credits spent)
	CacheHits   atomic.Int64
	RateLimited atomic.Int64 // 429 answers
}

type entry struct {
	body    []byte
	err     error
	expires time.Time
}

type call struct {
	done chan struct{}
	body []byte
	err  error
}

// NewClient returns a client for the API at base.
func NewClient(base, key string, lim *Limiter) *Client {
	return &Client{
		base: base, key: key, lim: lim,
		http:  &http.Client{Timeout: 30 * time.Second},
		cache: map[string]entry{}, calls: map[string]*call{},
	}
}

type backgroundKey struct{}

// Background marks requests nobody is waiting for. They leave part of each
// minute's credits to requests from users and the stream.
func Background(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

// policy decides what of an answer to cache and for how long.
type policy func(body []byte) (keep []byte, ttl time.Duration)

func keepFor(ttl time.Duration) policy {
	return func(body []byte) ([]byte, time.Duration) { return body, ttl }
}

// Limiter returns the client's credit limiter.
func (c *Client) Limiter() *Limiter { return c.lim }

// get returns the body of GET path?q. Answers are cached as cache says, and
// identical requests in flight are merged into one call.
func (c *Client) get(ctx context.Context, path string, q url.Values, cache policy) ([]byte, error) {
	k := path + "?" + q.Encode()
	c.mu.Lock()
	if e, ok := c.cache[k]; ok && time.Now().Before(e.expires) {
		c.mu.Unlock()
		c.CacheHits.Add(1)
		return e.body, e.err
	}
	cl, inFlight := c.calls[k]
	if !inFlight {
		cl = &call{done: make(chan struct{})}
		c.calls[k] = cl
	}
	c.mu.Unlock()

	if !inFlight {
		background := ctx.Value(backgroundKey{}) != nil
		// The call outlives the first caller, so a caller that gives up does
		// not fail the others waiting for the same answer.
		go func() {
			fctx, cancel := context.WithTimeout(context.Background(), fetchLimit)
			defer cancel()
			cl.body, cl.err = c.fetch(fctx, k, background)
			var ttl time.Duration
			if cl.err == nil {
				cl.body, ttl = cache(cl.body)
			}
			c.mu.Lock()
			delete(c.calls, k)
			var apiErr *APIError
			switch {
			case cl.err == nil:
				c.store(k, entry{body: cl.body, expires: time.Now().Add(ttl)})
			case errors.As(cl.err, &apiErr):
				keep := errorTTL
				if apiErr.Code == http.StatusBadRequest || apiErr.Code == http.StatusNotFound {
					keep = noDataTTL
				}
				c.store(k, entry{err: cl.err, expires: time.Now().Add(keep)})
			}
			c.mu.Unlock()
			close(cl.done)
		}()
	}
	select {
	case <-cl.done:
		return cl.body, cl.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// store adds a cache entry; call with c.mu held. The cache is bounded by
// entries and by bytes: when full, expired entries go first, then arbitrary
// ones until it is 10% under both limits.
func (c *Client) store(k string, e entry) {
	if old, ok := c.cache[k]; ok {
		c.bytes -= len(old.body)
		delete(c.cache, k)
	}
	if len(c.cache) >= maxCache || c.bytes+len(e.body) > maxBytes {
		now := time.Now()
		for key, old := range c.cache {
			if now.After(old.expires) {
				c.bytes -= len(old.body)
				delete(c.cache, key)
			}
		}
		for key, old := range c.cache {
			if len(c.cache) < maxCache*9/10 && c.bytes+len(e.body) < maxBytes*9/10 {
				break
			}
			c.bytes -= len(old.body)
			delete(c.cache, key)
		}
	}
	c.cache[k] = e
	c.bytes += len(e.body)
}

// fetch performs the request, spending one credit per attempt. A 429 waits
// for the next minute; network and server errors are retried briefly.
func (c *Client) fetch(ctx context.Context, pathQuery string, background bool) ([]byte, error) {
	var last error
	for attempt := 0; attempt < 4; attempt++ {
		if err := c.lim.reserve(ctx, background); err != nil {
			return nil, err
		}
		body, status, err := c.do(ctx, pathQuery)
		c.Requests.Add(1)
		if err != nil {
			last = err
			if !sleep(ctx, time.Second) {
				return nil, last
			}
			continue
		}
		code, msg := apiStatus(body)
		if code == 0 && status != http.StatusOK {
			code, msg = status, http.StatusText(status)
		}
		switch {
		case code == 0:
			return body, nil
		case code == http.StatusTooManyRequests:
			c.RateLimited.Add(1)
			c.lim.Exhaust() // the next Reserve waits for the next minute
			last = &APIError{Code: code, Message: msg}
		case code >= 500:
			last = &serverError{code: code, msg: msg}
			if !sleep(ctx, time.Second) {
				return nil, last
			}
		default:
			return nil, &APIError{Code: code, Message: msg}
		}
	}
	if apiErr, ok := last.(*APIError); ok && apiErr.Code == http.StatusTooManyRequests {
		return nil, &serverError{code: apiErr.Code, msg: "credit limit reached; try again in a minute"}
	}
	return nil, last
}

type serverError struct {
	code int
	msg  string
}

func (e *serverError) Error() string {
	return fmt.Sprintf("Twelve Data unavailable (%d): %s", e.code, e.msg)
}

func (c *Client) do(ctx context.Context, pathQuery string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+pathQuery, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "apikey "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err // url.Error repeats the URL; keep only the cause
		}
		return nil, 0, fmt.Errorf("request to Twelve Data failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	return body, resp.StatusCode, err
}

// apiStatus reads Twelve Data's error envelope {"status":"error","code":N}.
func apiStatus(body []byte) (int, string) {
	if !bytes.Contains(body, []byte(`"error"`)) {
		return 0, ""
	}
	var env struct {
		Status  string `json:"status"`
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &env) != nil || env.Status != "error" {
		return 0, ""
	}
	if env.Code == 0 {
		env.Code = http.StatusBadRequest
	}
	return env.Code, env.Message
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
