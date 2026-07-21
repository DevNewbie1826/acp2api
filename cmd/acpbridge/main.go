package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"acp2api/internal/bridge"
	"acp2api/internal/clock"
	"acp2api/internal/config"
	"acp2api/internal/httpapi"
	"acp2api/internal/store"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	settings, err := config.LoadFrom(os.LookupEnv)
	if err != nil {
		logger.Error("load configuration", "error", err)
		os.Exit(1)
	}
	database, err := store.Open(context.Background(), settings.SQLitePath, clock.RealClock{})
	if err != nil {
		logger.Error("open store", "error", err)
		os.Exit(1)
	}
	defer func() { _ = database.Close() }()

	manager := bridge.NewManager(database, clock.RealClock{}, logger)
	defer manager.Close()
	restore, cancelRestore := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelRestore()
	if err := manager.Restore(restore); err != nil {
		logger.Error("restore runtimes", "error", err)
		os.Exit(1)
	}

	compactionCtx, cancelCompaction := context.WithCancel(context.Background())
	defer cancelCompaction()
	if err := manager.StartCompaction(compactionCtx, bridge.CompactionConfig{
		Interval:      settings.CompactInterval,
		EventRetain:   settings.EventRetain,
		CommandMaxAge: settings.CommandMaxAge,
		DeletedMaxAge: settings.DeletedMaxAge,
	}); err != nil {
		logger.Error("start compaction", "error", err)
		os.Exit(1)
	}

	server := &http.Server{
		Addr:              settings.ListenAddress,
		Handler:           httpapi.NewServer(manager, logger).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	stop, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	shutdownComplete := make(chan struct{})
	go func() {
		<-stop.Done()
		defer close(shutdownComplete)
		shutdown, cancel := context.WithTimeout(context.Background(), settings.ShutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			logger.Error("shutdown server", "error", err)
		}
	}()

	logger.Info("starting ACP Bridge", "listen_address", settings.ListenAddress)
	err = server.ListenAndServe()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("serve", "error", err)
		os.Exit(1)
	}
	if errors.Is(err, http.ErrServerClosed) {
		<-shutdownComplete
	}
}
