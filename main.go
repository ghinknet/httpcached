package main

import (
	"os"
	"os/signal"
	"syscall"
	"time"

	"httpcached/internal/cache"
	"httpcached/internal/infra/config"
	"httpcached/internal/infra/handler"
	"httpcached/internal/infra/logger"

	"go.uber.org/zap"
)

func main() {
	// Load static config
	config.Init()
	defer config.Cleanup()

	// Init logger
	logger.Init()
	defer logger.Cleanup()

	// Init the reverse-proxy cache (store, rules, sites, downloader, caretaker).
	if err := cache.Init(); err != nil {
		logger.L.Fatal("failed to initialize cache", zap.Error(err))
	}
	defer cache.Cleanup()

	// Run main server
	app := handler.Run()

	// Setup signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Wait for shutdown signal
	sig := <-sigChan
	logger.L.Info("received shutdown signal", zap.Any("signal", sig))

	// Release clients waiting on the origin first: otherwise the drain window is
	// spent on requests that can no longer be answered, and their fills are cut
	// short instead of landing.
	cache.StopServing()

	// Graceful shutdown with 5 second timeout
	if err := app.ShutdownWithTimeout(5 * time.Second); err != nil {
		logger.L.Error("error during graceful shutdown", zap.Error(err))
	}
}
