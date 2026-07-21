package config_test

import (
	"errors"
	"testing"
	"time"

	"acp2api/internal/config"
)

func TestLoadFrom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		env     map[string]string
		want    config.Config
		wantErr error
	}{
		{
			name: "uses defaults when variables are absent",
			want: config.Config{
				ListenAddress:   config.DefaultListenAddress,
				SQLitePath:      config.DefaultSQLitePath,
				ShutdownTimeout: config.DefaultShutdownTimeout,
				CompactInterval: config.DefaultCompactInterval,
				EventRetain:     config.DefaultEventRetain,
				CommandMaxAge:   config.DefaultCommandMaxAge,
				DeletedMaxAge:   config.DefaultDeletedMaxAge,
			},
		},
		{
			name: "parses explicit values",
			env: map[string]string{
				config.EnvListenAddress:   "127.0.0.1:9090",
				config.EnvSQLitePath:      "state/bridge.sqlite",
				config.EnvShutdownTimeout: "45s",
			},
			want: config.Config{
				ListenAddress:   "127.0.0.1:9090",
				SQLitePath:      "state/bridge.sqlite",
				ShutdownTimeout: 45 * time.Second,
				CompactInterval: config.DefaultCompactInterval,
				EventRetain:     config.DefaultEventRetain,
				CommandMaxAge:   config.DefaultCommandMaxAge,
				DeletedMaxAge:   config.DefaultDeletedMaxAge,
			},
		},
		{
			name: "rejects invalid listen address",
			env: map[string]string{
				config.EnvListenAddress: "127.0.0.1",
			},
			wantErr: config.ErrInvalidListenAddress,
		},
		{
			name: "rejects port zero",
			env: map[string]string{
				config.EnvListenAddress: "127.0.0.1:0",
			},
			wantErr: config.ErrInvalidListenAddress,
		},
		{
			name: "rejects non-loopback listener",
			env: map[string]string{
				config.EnvListenAddress: "0.0.0.0:8080",
			},
			wantErr: config.ErrInvalidListenAddress,
		},
		{
			name: "rejects blank SQLite path",
			env: map[string]string{
				config.EnvSQLitePath: "  ",
			},
			wantErr: config.ErrInvalidSQLitePath,
		},
		{
			name: "rejects non-positive shutdown timeout",
			env: map[string]string{
				config.EnvShutdownTimeout: "0s",
			},
			wantErr: config.ErrInvalidShutdownTimeout,
		},
		{
			name: "rejects malformed shutdown timeout",
			env: map[string]string{
				config.EnvShutdownTimeout: "soon",
			},
			wantErr: config.ErrInvalidShutdownTimeout,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := config.LoadFrom(lookup(tt.env))

			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("error = %v, want errors.Is(..., %v)", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("load config: %v", err)
			}
			if got != tt.want {
				t.Errorf("config = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  config.Config
		wantErr error
	}{
		{
			name: "accepts IPv6 listen address and largest TCP port",
			config: config.Config{
				ListenAddress:   "[::1]:65535",
				SQLitePath:      ":memory:",
				ShutdownTimeout: time.Second,
				CompactInterval: time.Minute,
				EventRetain:     100,
				CommandMaxAge:   time.Hour,
				DeletedMaxAge:   time.Hour,
			},
		},
		{
			name: "rejects port above TCP range",
			config: config.Config{
				ListenAddress:   "127.0.0.1:65536",
				SQLitePath:      ":memory:",
				ShutdownTimeout: time.Second,
				CompactInterval: time.Minute,
				EventRetain:     100,
				CommandMaxAge:   time.Hour,
				DeletedMaxAge:   time.Hour,
			},
			wantErr: config.ErrInvalidListenAddress,
		},
		{
			config: config.Config{
				ListenAddress:   "127.0.0.1:8080",
				SQLitePath:      "state\x00.db",
				ShutdownTimeout: time.Second,
				CompactInterval: time.Minute,
				EventRetain:     100,
				CommandMaxAge:   time.Hour,
				DeletedMaxAge:   time.Hour,
			},
			wantErr: config.ErrInvalidSQLitePath,
		},
		{
			config: config.Config{
				ListenAddress:   "127.0.0.1:8080",
				SQLitePath:      ":memory:",
				ShutdownTimeout: -time.Second,
				CompactInterval: time.Minute,
				EventRetain:     100,
				CommandMaxAge:   time.Hour,
				DeletedMaxAge:   time.Hour,
			},
			wantErr: config.ErrInvalidShutdownTimeout,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if tt.wantErr == nil && err != nil {
				t.Fatalf("validate: %v", err)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("error = %v, want errors.Is(..., %v)", err, tt.wantErr)
			}
		})
	}
}

func TestLoadFromRejectsNilLookup(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFrom(nil)
	if !errors.Is(err, config.ErrInvalidEnvironment) {
		t.Errorf("error = %v, want errors.Is(..., ErrInvalidEnvironment)", err)
	}
}

func lookup(values map[string]string) config.LookupEnv {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}
