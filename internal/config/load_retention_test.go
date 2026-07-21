package config_test

import (
	"errors"
	"testing"
	"time"

	"acp2api/internal/config"
)

func TestLoadFromRetention(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		env     map[string]string
		want    config.Config
		wantErr error
	}{
		{
			name: "parses compact interval override",
			env: map[string]string{
				config.EnvCompactInterval: "30m",
			},
			want: config.Config{
				ListenAddress:   config.DefaultListenAddress,
				SQLitePath:      config.DefaultSQLitePath,
				ShutdownTimeout: config.DefaultShutdownTimeout,
				CompactInterval: 30 * time.Minute,
				EventRetain:     config.DefaultEventRetain,
				CommandMaxAge:   config.DefaultCommandMaxAge,
				DeletedMaxAge:   config.DefaultDeletedMaxAge,
			},
		},
		{
			name: "parses event retain override",
			env: map[string]string{
				config.EnvEventRetain: "500",
			},
			want: config.Config{
				ListenAddress:   config.DefaultListenAddress,
				SQLitePath:      config.DefaultSQLitePath,
				ShutdownTimeout: config.DefaultShutdownTimeout,
				CompactInterval: config.DefaultCompactInterval,
				EventRetain:     500,
				CommandMaxAge:   config.DefaultCommandMaxAge,
				DeletedMaxAge:   config.DefaultDeletedMaxAge,
			},
		},
		{
			name: "parses command max age override",
			env: map[string]string{
				config.EnvCommandMaxAge: "2h",
			},
			want: config.Config{
				ListenAddress:   config.DefaultListenAddress,
				SQLitePath:      config.DefaultSQLitePath,
				ShutdownTimeout: config.DefaultShutdownTimeout,
				CompactInterval: config.DefaultCompactInterval,
				EventRetain:     config.DefaultEventRetain,
				CommandMaxAge:   2 * time.Hour,
				DeletedMaxAge:   config.DefaultDeletedMaxAge,
			},
		},
		{
			name: "parses deleted max age override",
			env: map[string]string{
				config.EnvDeletedMaxAge: "72h",
			},
			want: config.Config{
				ListenAddress:   config.DefaultListenAddress,
				SQLitePath:      config.DefaultSQLitePath,
				ShutdownTimeout: config.DefaultShutdownTimeout,
				CompactInterval: config.DefaultCompactInterval,
				EventRetain:     config.DefaultEventRetain,
				CommandMaxAge:   config.DefaultCommandMaxAge,
				DeletedMaxAge:   72 * time.Hour,
			},
		},
		{
			name: "rejects malformed compact interval",
			env: map[string]string{
				config.EnvCompactInterval: "soon",
			},
			wantErr: config.ErrInvalidCompactInterval,
		},
		{
			name: "rejects non-positive compact interval",
			env: map[string]string{
				config.EnvCompactInterval: "0s",
			},
			wantErr: config.ErrInvalidCompactInterval,
		},
		{
			name: "rejects non-numeric event retain",
			env: map[string]string{
				config.EnvEventRetain: "many",
			},
			wantErr: config.ErrInvalidEventRetain,
		},
		{
			name: "rejects zero event retain",
			env: map[string]string{
				config.EnvEventRetain: "0",
			},
			wantErr: config.ErrInvalidEventRetain,
		},
		{
			name: "rejects malformed command max age",
			env: map[string]string{
				config.EnvCommandMaxAge: "later",
			},
			wantErr: config.ErrInvalidCommandMaxAge,
		},
		{
			name: "rejects non-positive command max age",
			env: map[string]string{
				config.EnvCommandMaxAge: "0s",
			},
			wantErr: config.ErrInvalidCommandMaxAge,
		},
		{
			name: "rejects malformed deleted max age",
			env: map[string]string{
				config.EnvDeletedMaxAge: "never",
			},
			wantErr: config.ErrInvalidDeletedMaxAge,
		},
		{
			name: "rejects non-positive deleted max age",
			env: map[string]string{
				config.EnvDeletedMaxAge: "0s",
			},
			wantErr: config.ErrInvalidDeletedMaxAge,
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
