package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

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
	defer database.Close()

	manager := bridge.NewManager(database, clock.RealClock{}, logger)
	defer manager.Close()
	if err := manager.Restore(context.Background()); err != nil {
		logger.Error("restore runtimes", "error", err)
		os.Exit(1)
	}

	server := &http.Server{
		Addr:    settings.ListenAddress,
		Handler: httpapi.NewServer(manager, logger).Handler(),
	}
	stop, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go func() {
		<-stop.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), settings.ShutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			logger.Error("shutdown server", "error", err)
		}
	}()

	logger.Info("starting ACP Bridge", "listen_address", settings.ListenAddress)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("serve", "error", err)
		os.Exit(1)
	}
}
