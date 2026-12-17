package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"reverse-tunnel/internal/config"
	"reverse-tunnel/internal/tunnel"
	"strings"
	"syscall"
)

const envFileName = ".env.example"

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	if err := config.LoadDotEnv(envFileName); err != nil {
		return fmt.Errorf("failed to load %s: %w", envFileName, err)
	}

	cfg := config.Config{
		TunnelKey: strings.TrimSpace(os.Getenv("TUNNEL_KEY")),
	}
	listenAddr := strings.TrimSpace(os.Getenv("LISTEN_ADDR"))

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	return tunnel.RunServer(sigCtx, cfg, listenAddr)
}
