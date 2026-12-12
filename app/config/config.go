// Package config reads the engine's settings from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds every setting the engine needs. Secrets come only from the
// environment and are never logged.
type Config struct {
	Addr          string // HTTP listen address
	DBPath        string // SQLite file
	APIKey        string // Twelve Data key (secret)
	RESTBaseURL   string // Twelve Data REST base URL
	WSURL         string // Twelve Data WebSocket URL ("" = SDK default)
	FeedEnabled   bool   // open the live WebSocket (production only)
	CreditsPerMin int    // REST credits per minute
	MaxLiveSyms   int    // WebSocket symbol limit
	SyncFull      bool   // SQLite synchronous=FULL (else NORMAL)
	Workers       int    // live tick workers
	LogLevel      string
	StallTimeout  time.Duration // rebuild the feed after this long without data
}

// Load reads the configuration. It returns an error only for malformed values.
func Load() (Config, error) {
	c := Config{
		Addr:          env("ADDR", ":"+env("PORT", "8080")), // hosts such as Railway set PORT
		DBPath:        env("DB_PATH", "data/alerts.db"),
		APIKey:        os.Getenv("TWELVEDATA_API_KEY"),
		RESTBaseURL:   strings.TrimRight(env("TWELVEDATA_REST_URL", "https://api.twelvedata.com"), "/"),
		WSURL:         os.Getenv("TWELVEDATA_WS_URL"),
		LogLevel:      env("LOG_LEVEL", "info"),
		CreditsPerMin: 600,
		MaxLiveSyms:   500,
		SyncFull:      true,
		Workers:       16,
		StallTimeout:  20 * time.Second,
	}
	var err error
	if c.FeedEnabled, err = boolEnv("FEED_ENABLED", false); err != nil {
		return c, err
	}
	if c.SyncFull, err = boolEnv("SQLITE_SYNC_FULL", c.SyncFull); err != nil {
		return c, err
	}
	if c.CreditsPerMin, err = intEnv("CREDITS_PER_MIN", c.CreditsPerMin); err != nil {
		return c, err
	}
	if c.MaxLiveSyms, err = intEnv("MAX_LIVE_SYMBOLS", c.MaxLiveSyms); err != nil {
		return c, err
	}
	if c.Workers, err = intEnv("WORKERS", c.Workers); err != nil {
		return c, err
	}
	if v := os.Getenv("STALL_TIMEOUT"); v != "" {
		if c.StallTimeout, err = time.ParseDuration(v); err != nil {
			return c, fmt.Errorf("STALL_TIMEOUT: %w", err)
		}
	}
	if c.FeedEnabled && c.APIKey == "" {
		return c, fmt.Errorf("FEED_ENABLED=true needs TWELVEDATA_API_KEY")
	}
	return c, nil
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func boolEnv(name string, def bool) (bool, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def, fmt.Errorf("%s: %w", name, err)
	}
	return b, nil
}

func intEnv(name string, def int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def, fmt.Errorf("%s: want a positive integer", name)
	}
	return n, nil
}
