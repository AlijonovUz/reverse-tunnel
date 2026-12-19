package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"reverse-tunnel/internal/config"
	"reverse-tunnel/internal/tunnel"
	"strings"
	"syscall"
)

const envFileName = ".env" // Optional environment file loaded when the server starts

// main is the entry point for the tunnel server and exits on fatal errors.
func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

// run loads optional environment variables, sets up signal handling, and starts the tunnel server.
func run(ctx context.Context) error {
	if err := config.LoadDotEnv(envFileName); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("failed to load %s: %w", envFileName, err)
	}

	cfg := config.Config{
		TunnelKey: strings.TrimSpace(os.Getenv("TUNNEL_KEY")),
	}
	listenAddr := strings.TrimSpace(os.Getenv("LISTEN_ADDR"))

	// Cancel context on SIGINT or SIGTERM to trigger graceful server shutdown.
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := tunnel.RunServer(sigCtx, cfg, listenAddr); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("server stopped with error: %w", err)
	}

	return nil
}
