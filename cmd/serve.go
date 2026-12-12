package cmd

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Awannit/alert-engine/app/alert"
	"github.com/Awannit/alert-engine/app/config"
	"github.com/Awannit/alert-engine/app/engine"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/server"
	"github.com/Awannit/alert-engine/app/store"
	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"
)

func init() {
	root.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API, the engine and (if FEED_ENABLED) the live feed",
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
	eng := engine.New(db, index, nil, log)

	metrics := func() any {
		return gin.H{
			"rules": index.Count(), "symbols_in_memory": eng.Symbols(),
			"ticks_applied": eng.Ticks.Load(), "alerts_fired": eng.AlertsFired.Load(),
			"old_ticks_dropped": eng.OldDropped.Load(), "commit_failures": eng.CommitFails.Load(),
			"tick_batch_latency": eng.Process.Summary(), "db_commit": db.Commit.Summary(), "db_write_wait": db.Wait.Summary(),
		}
	}
	router := server.New(log, metrics,
		rule.NewController(rules, log),
		alert.NewController(alert.NewRepository(db), log),
		engine.NewController(eng, log),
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
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	_ = l.UnmarshalText([]byte(level))
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
