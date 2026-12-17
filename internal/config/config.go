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

type Config struct {
	ServerAddr string `json:"server_addr"`
	LocalAddr  string `json:"local_addr"`
	TunnelKey  string `json:"tunnel_key"`
}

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

func InitFromEnv(serverAddr, localAddr string, keyBytes int) (Config, error) {
	serverAddr = strings.TrimSpace(serverAddr)
	localAddr = strings.TrimSpace(localAddr)

	if serverAddr == "" {
		return Config{}, errors.New("server address cannot be empty")
	}

	if localAddr == "" {
		return Config{}, errors.New("local address cannot be empty")
	}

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

func Save(path string, cfg Config) error {
	path = filepath.Clean(strings.TrimSpace(path))
	if path == "" {
		return errors.New("config path cannot be empty")
	}

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}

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
