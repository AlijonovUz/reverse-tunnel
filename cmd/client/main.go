package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"reverse-tunnel/internal/config"
	"reverse-tunnel/internal/tunnel"
	"strings"
	"syscall"
)

const (
	defaultConfigDir  = ".reverse-tunnel" // Hidden directory in user home for storing config
	defaultConfigFile = "config.json"     // Default client configuration filename
	defaultKeyBytes   = 32                // Byte length for auto-generated tunnel keys (256-bit)
)

// main is the CLI entry point for the tunnel client.
func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

// run dispatches the CLI subcommand (init or run) to its handler.
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		printUsage()
		return errors.New("subcommand is required: init or run")
	}

	switch args[0] {
	case "help", "-h", "--help":
		printUsage()
		return nil
	case "init":
		return runInit(args[1:])
	case "run":
		return runClient(ctx, args[1:])
	default:
		printUsage()
		return fmt.Errorf("unknown subcommand %q: expected init or run", args[0])
	}
}

// runInit parses init flags, generates a key if omitted, and writes the client config file.
func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)

	defaultPath, err := defaultConfigPath()
	if err != nil {
		return err
	}

	configPath := fs.String("config", defaultPath, "path to config JSON file")
	serverAddr := fs.String("server", "", "tunnel server WebSocket address")
	localAddr := fs.String("local", "", "local service address")
	tunnelKey := fs.String("key", "", "tunnel key (if omitted, a new key is generated)")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("failed to parse init flags: %w", err)
	}

	srv := strings.TrimSpace(*serverAddr)
	if srv == "" {
		return fmt.Errorf("server address is required")
	}

	loc := strings.TrimSpace(*localAddr)
	if loc == "" {
		return fmt.Errorf("local address is required")
	}

	key := strings.TrimSpace(*tunnelKey)
	generated := false
	if key == "" {
		var err error
		key, err = config.GenerateKey(defaultKeyBytes)
		if err != nil {
			return fmt.Errorf("failed to generate tunnel key: %w", err)
		}
		generated = true
	}

	cfg := config.Config{
		ServerAddr: srv,
		LocalAddr:  loc,
		TunnelKey:  key,
	}

	if err := config.Save(*configPath, cfg); err != nil {
		return fmt.Errorf("failed to save config: %w", err)
	}

	fmt.Printf("Config saved to %s\n", *configPath)
	if generated {
		fmt.Printf("Generated TUNNEL_KEY (set this on server): %s\n", key)
	}

	return nil
}

// runClient loads the saved configuration and runs the tunnel client until interrupted.
func runClient(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)

	defaultPath, err := defaultConfigPath()
	if err != nil {
		return err
	}

	configPath := fs.String("config", defaultPath, "path to config JSON file")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("failed to parse run flags: %w", err)
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Treat signal-initiated context cancellation as a clean exit rather than an error.
	if err := tunnel.RunClient(sigCtx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("client stopped with error: %w", err)
	}

	return nil
}

// printUsage writes top-level CLI help information to standard output.
func printUsage() {
	fmt.Println(`Usage:
  reverse-tunnel-client <command> [flags]

Commands:
  init    Initialize client configuration file
  run     Start the reverse tunnel client

Run 'reverse-tunnel-client <command> -h' for command-specific flags.`)
}

// defaultConfigPath returns the default path to config.json under the user's home directory.
func defaultConfigPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("failed to resolve home directory: %w", err)
	}

	return filepath.Join(home, defaultConfigDir, defaultConfigFile), nil
}
