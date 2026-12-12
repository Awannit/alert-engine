package cmd

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Awannit/alert-engine/app/alert"
	"github.com/Awannit/alert-engine/app/backtest"
	"github.com/Awannit/alert-engine/app/config"
	"github.com/Awannit/alert-engine/app/daily"
	"github.com/Awannit/alert-engine/app/engine"
	"github.com/Awannit/alert-engine/app/feed"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/server"
	"github.com/Awannit/alert-engine/app/store"
	"github.com/Awannit/alert-engine/app/web"
	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"
)

func init() {
	root.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API, the engine, the daily worker and (if FEED_ENABLED) the live feed",
		RunE:  func(cmd *cobra.Command, _ []string) error { return serve(cmd.Context()) },
	})
}

func serve(ctx context.Context) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(cfg.DBPath, cfg.SyncFull)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	index := rule.NewIndex()
	rules := rule.NewService(db, index, cfg.MaxLiveSyms)
	n, err := rules.Load(ctx)
	if err != nil {
		return err
	}
	eng := engine.New(db, index, log)
	md := marketdata.NewClient(cfg.RESTBaseURL, cfg.APIKey, marketdata.NewLimiter(cfg.CreditsPerMin))
	bt := backtest.NewService(md, 8)

	// Daily and news rules need the REST API, so they wait for a key.
	worker := daily.NewWorker(db, index, bt, md, log)
	workCtx, stopWork := context.WithCancel(ctx)
	defer stopWork()
	var workDone sync.WaitGroup
	if cfg.APIKey != "" {
		workDone.Add(1)
		go func() {
			defer workDone.Done()
			worker.Run(workCtx)
		}()
	}

	var live *feed.Feed
	var feedDone sync.WaitGroup
	feedCtx, stopFeed := context.WithCancel(ctx)
	defer stopFeed()
	if cfg.FeedEnabled {
		live = feed.New(feed.Options{APIKey: cfg.APIKey, URL: cfg.WSURL, MaxSymbols: cfg.MaxLiveSyms,
			Workers: cfg.Workers, StallTimeout: cfg.StallTimeout, History: md}, index, eng, log)
		feedDone.Add(1)
		go func() {
			defer feedDone.Done()
			live.Run(feedCtx)
		}()
	}

	metrics := func() any {
		out := gin.H{
			"rules": index.Count(), "symbols_in_memory": eng.Symbols(),
			"ticks_applied": eng.Ticks.Load(), "ticks_failed": eng.Failed.Load(), "alerts_fired": eng.AlertsFired.Load(),
			"late_corrections": eng.Corrections.Load(), "late_ignored": eng.LateIgnored.Load(),
			"commit_failures": eng.CommitFails.Load(), "detect_latency": eng.Detect.Summary(),
			"tick_batch_latency": eng.Process.Summary(), "db_commit": db.Commit.Summary(), "db_write_wait": db.Wait.Summary(),
			"rest_requests": md.Requests.Load(), "rest_cache_hits": md.CacheHits.Load(),
			"rest_429": md.RateLimited.Load(), "rest_credits_this_minute": md.Limiter().Used(),
		}
		out["daily_rules"] = len(index.Daily())
		out["daily_alerts_fired"], out["daily_errors"] = worker.Fired.Load(), worker.Errors.Load()
		out["daily_pass_ms"] = worker.PassMS.Load()
		if live != nil {
			out["feed"] = live.Stats()
		}
		return out
	}
	router := server.New(log, metrics,
		rule.NewController(rules, log),
		alert.NewController(alert.NewRepository(db), log),
		engine.NewController(eng, log),
		backtest.NewController(bt, rules, log),
		web.Pages{},
	)
	srv := &http.Server{
		Addr: cfg.Addr, Handler: router,
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 60 * time.Second,
		WriteTimeout: 180 * time.Second, IdleTimeout: 120 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("listening", "addr", cfg.Addr, "rules", n, "feed", cfg.FeedEnabled, "sync_full", cfg.SyncFull)

	select {
	case <-ctx.Done():
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	log.Info("shutting down")
	stopFeed()
	feedDone.Wait() // no more live writes before the database closes
	stopWork()
	workDone.Wait()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	_ = l.UnmarshalText([]byte(level))
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
