package config

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	EnvListenAddress   = "ACP2API_LISTEN_ADDRESS"
	EnvSQLitePath      = "ACP2API_SQLITE_PATH"
	EnvShutdownTimeout = "ACP2API_SHUTDOWN_TIMEOUT"

	DefaultListenAddress   = "127.0.0.1:8080"
	DefaultSQLitePath      = "acp2api.sqlite"
	DefaultShutdownTimeout = 15 * time.Second
)

var (
	ErrInvalidEnvironment     = errors.New("invalid environment")
	ErrInvalidListenAddress   = errors.New("invalid listen address")
	ErrInvalidSQLitePath      = errors.New("invalid SQLite path")
	ErrInvalidShutdownTimeout = errors.New("invalid shutdown timeout")
)

type LookupEnv func(string) (string, bool)

type Config struct {
	ListenAddress   string
	SQLitePath      string
	ShutdownTimeout time.Duration
}

func LoadFrom(lookup LookupEnv) (Config, error) {
	if lookup == nil {
		return Config{}, fmt.Errorf("%w: lookup is nil", ErrInvalidEnvironment)
	}

	config := Config{
		ListenAddress:   valueOrDefault(lookup, EnvListenAddress, DefaultListenAddress),
		SQLitePath:      valueOrDefault(lookup, EnvSQLitePath, DefaultSQLitePath),
		ShutdownTimeout: DefaultShutdownTimeout,
	}
	if raw, ok := lookup(EnvShutdownTimeout); ok {
		timeout, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("%w: %q", ErrInvalidShutdownTimeout, raw)
		}
		config.ShutdownTimeout = timeout
	}
	if err := config.Validate(); err != nil {
		return Config{}, err
	}
	return config, nil
}

func (c Config) Validate() error {
	if err := validateListenAddress(c.ListenAddress); err != nil {
		return err
	}
	if strings.TrimSpace(c.SQLitePath) == "" || strings.ContainsRune(c.SQLitePath, '\x00') {
		return fmt.Errorf("%w: %q", ErrInvalidSQLitePath, c.SQLitePath)
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("%w: %s", ErrInvalidShutdownTimeout, c.ShutdownTimeout)
	}
	return nil
}

func valueOrDefault(lookup LookupEnv, key, fallback string) string {
	if value, ok := lookup(key); ok {
		return value
	}
	return fallback
}

func validateListenAddress(address string) error {
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return fmt.Errorf("%w: %q", ErrInvalidListenAddress, address)
	}
	port, err := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || port == 0 {
		return fmt.Errorf("%w: %q", ErrInvalidListenAddress, address)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%w: %q must be a loopback address", ErrInvalidListenAddress, address)
	}
	return nil
}
