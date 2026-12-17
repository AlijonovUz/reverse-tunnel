package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Config holds the connection and authentication settings for the tunnel client and server.
type Config struct {
	ServerAddr string `json:"server_addr"` // Tunnel server WebSocket URL (e.g. ws://host/ws)
	LocalAddr  string `json:"local_addr"`  // Local HTTP service base URL to forward requests to
	TunnelKey  string `json:"tunnel_key"`  // Shared secret key authenticating the client to the server
}

// Validate checks that all required configuration fields are non-empty.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ServerAddr) == "" {
		return errors.New("server address is required")
	}

	if strings.TrimSpace(c.LocalAddr) == "" {
		return errors.New("local address is required")
	}

	if strings.TrimSpace(c.TunnelKey) == "" {
		return errors.New("tunnel key is required")
	}

	return nil
}

// GenerateKey creates a cryptographically random hex-encoded key of numBytes length.
func GenerateKey(numBytes int) (string, error) {
	if numBytes <= 0 {
		return "", errors.New("numBytes must be greater than 0")
	}

	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("failed to generate random tunnel key: %w", err)
	}

	return hex.EncodeToString(buf), nil
}

// InitFromEnv builds a Config from the given addresses and the TUNNEL_KEY environment variable.
func InitFromEnv(serverAddr, localAddr string, keyBytes int) (Config, error) {
	serverAddr = strings.TrimSpace(serverAddr)
	localAddr = strings.TrimSpace(localAddr)

	if serverAddr == "" {
		return Config{}, errors.New("server address cannot be empty")
	}

	if localAddr == "" {
		return Config{}, errors.New("local address cannot be empty")
	}

	// Generate a new random key when TUNNEL_KEY is not provided in the environment.
	key := strings.TrimSpace(os.Getenv("TUNNEL_KEY"))
	if key == "" {
		var err error
		key, err = GenerateKey(keyBytes)
		if err != nil {
			return Config{}, err
		}
	}

	cfg := Config{
		ServerAddr: serverAddr,
		LocalAddr:  localAddr,
		TunnelKey:  key,
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// Save validates cfg and writes it as indented JSON with owner-only permissions.
func Save(path string, cfg Config) error {
	path = filepath.Clean(strings.TrimSpace(path))
	if path == "" {
		return errors.New("config path cannot be empty")
	}

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}

	// Restrict directory (0700) and file (0600) permissions because the file contains TunnelKey.
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("failed to create config directory: %w", err)
	}

	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal config to JSON: %w", err)
	}

	if err := os.WriteFile(path, data, 0600); err != nil {
		return fmt.Errorf("failed to write config file: %w", err)
	}

	return nil
}

// Load reads, unmarshals, and validates a JSON configuration file from path.
func Load(path string) (Config, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return Config{}, errors.New("config path cannot be empty")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("failed to read config: %w", err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("failed to parse config JSON: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("invalid config values: %w", err)
	}

	return cfg, nil
}
