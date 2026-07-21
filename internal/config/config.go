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
	EnvCompactInterval = "ACP2API_COMPACT_INTERVAL"
	EnvEventRetain     = "ACP2API_EVENT_RETAIN"
	EnvCommandMaxAge   = "ACP2API_COMMAND_MAX_AGE"
	EnvDeletedMaxAge   = "ACP2API_DELETED_MAX_AGE"

	DefaultListenAddress   = "127.0.0.1:8080"
	DefaultSQLitePath      = "acp2api.sqlite"
	DefaultShutdownTimeout = 15 * time.Second
	DefaultCompactInterval = 10 * time.Minute
	DefaultEventRetain     = 200
	DefaultCommandMaxAge   = 24 * time.Hour
	DefaultDeletedMaxAge   = 168 * time.Hour
)

var (
	ErrInvalidEnvironment     = errors.New("invalid environment")
	ErrInvalidListenAddress   = errors.New("invalid listen address")
	ErrInvalidSQLitePath      = errors.New("invalid SQLite path")
	ErrInvalidShutdownTimeout = errors.New("invalid shutdown timeout")
	ErrInvalidCompactInterval = errors.New("invalid compact interval")
	ErrInvalidEventRetain     = errors.New("invalid event retain")
	ErrInvalidCommandMaxAge   = errors.New("invalid command max age")
	ErrInvalidDeletedMaxAge   = errors.New("invalid deleted max age")
)

type LookupEnv func(string) (string, bool)

type Config struct {
	ListenAddress   string
	SQLitePath      string
	ShutdownTimeout time.Duration
	CompactInterval time.Duration
	EventRetain     int
	CommandMaxAge   time.Duration
	DeletedMaxAge   time.Duration
}

func LoadFrom(lookup LookupEnv) (Config, error) {
	if lookup == nil {
		return Config{}, fmt.Errorf("%w: lookup is nil", ErrInvalidEnvironment)
	}

	config := Config{
		ListenAddress:   valueOrDefault(lookup, EnvListenAddress, DefaultListenAddress),
		SQLitePath:      valueOrDefault(lookup, EnvSQLitePath, DefaultSQLitePath),
		ShutdownTimeout: DefaultShutdownTimeout,
		CompactInterval: DefaultCompactInterval,
		EventRetain:     DefaultEventRetain,
		CommandMaxAge:   DefaultCommandMaxAge,
		DeletedMaxAge:   DefaultDeletedMaxAge,
	}
	if raw, ok := lookup(EnvShutdownTimeout); ok {
		timeout, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("%w: %q", ErrInvalidShutdownTimeout, raw)
		}
		config.ShutdownTimeout = timeout
	}
	if raw, ok := lookup(EnvCompactInterval); ok {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("%w: %q", ErrInvalidCompactInterval, raw)
		}
		config.CompactInterval = d
	}
	if raw, ok := lookup(EnvEventRetain); ok {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("%w: %q", ErrInvalidEventRetain, raw)
		}
		config.EventRetain = n
	}
	if raw, ok := lookup(EnvCommandMaxAge); ok {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("%w: %q", ErrInvalidCommandMaxAge, raw)
		}
		config.CommandMaxAge = d
	}
	if raw, ok := lookup(EnvDeletedMaxAge); ok {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return Config{}, fmt.Errorf("%w: %q", ErrInvalidDeletedMaxAge, raw)
		}
		config.DeletedMaxAge = d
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
	if c.CompactInterval <= 0 {
		return fmt.Errorf("%w: %s", ErrInvalidCompactInterval, c.CompactInterval)
	}
	if c.EventRetain < 1 {
		return fmt.Errorf("%w: %d", ErrInvalidEventRetain, c.EventRetain)
	}
	if c.CommandMaxAge <= 0 {
		return fmt.Errorf("%w: %s", ErrInvalidCommandMaxAge, c.CommandMaxAge)
	}
	if c.DeletedMaxAge <= 0 {
		return fmt.Errorf("%w: %s", ErrInvalidDeletedMaxAge, c.DeletedMaxAge)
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
