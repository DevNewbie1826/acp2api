package domain_test

import (
	"errors"
	"strings"
	"testing"

	"acp2api/internal/domain"
)

type idParser func(string) (string, error)

func TestParsePrefixedIDs(t *testing.T) {
	t.Parallel()

	validToken := strings.Repeat("a", 32)
	tests := []struct {
		name    string
		parse   idParser
		raw     string
		want    string
		wantErr bool
	}{
		{
			name: "workspace accepts canonical value",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseWorkspaceID(raw)
				return id.String(), err
			},
			raw:  "ws_" + validToken,
			want: "ws_" + validToken,
		},
		{
			name: "runtime accepts canonical value",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseRuntimeID(raw)
				return id.String(), err
			},
			raw:  "rt_" + validToken,
			want: "rt_" + validToken,
		},
		{
			name: "session accepts canonical value",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseSessionID(raw)
				return id.String(), err
			},
			raw:  "ses_" + validToken,
			want: "ses_" + validToken,
		},
		{
			name: "command accepts canonical value",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseCommandID(raw)
				return id.String(), err
			},
			raw:  "cmd_" + validToken,
			want: "cmd_" + validToken,
		},
		{
			name: "workspace rejects empty value",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseWorkspaceID(raw)
				return id.String(), err
			},
			wantErr: true,
		},
		{
			name: "runtime rejects wrong prefix",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseRuntimeID(raw)
				return id.String(), err
			},
			raw:     "ws_" + validToken,
			wantErr: true,
		},
		{
			name: "session rejects short token",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseSessionID(raw)
				return id.String(), err
			},
			raw:     "ses_short",
			wantErr: true,
		},
		{
			name: "command rejects uppercase token",
			parse: func(raw string) (string, error) {
				id, err := domain.ParseCommandID(raw)
				return id.String(), err
			},
			raw:     "cmd_" + strings.Repeat("A", 32),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.parse(tt.raw)

			if tt.wantErr {
				if !errors.Is(err, domain.ErrInvalidID) {
					t.Fatalf("error = %v, want errors.Is(..., ErrInvalidID)", err)
				}
				var validationErr *domain.ValidationError
				if !errors.As(err, &validationErr) {
					t.Fatalf("error = %T, want *domain.ValidationError", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if got != tt.want {
				t.Errorf("ID = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNewPrefixedIDs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prefix  string
		newID   func() (string, error)
		parseID idParser
	}{
		{
			name:   "workspace",
			prefix: "ws_",
			newID: func() (string, error) {
				id, err := domain.NewWorkspaceID()
				return id.String(), err
			},
			parseID: func(raw string) (string, error) {
				id, err := domain.ParseWorkspaceID(raw)
				return id.String(), err
			},
		},
		{
			name:   "runtime",
			prefix: "rt_",
			newID: func() (string, error) {
				id, err := domain.NewRuntimeID()
				return id.String(), err
			},
			parseID: func(raw string) (string, error) {
				id, err := domain.ParseRuntimeID(raw)
				return id.String(), err
			},
		},
		{
			name:   "session",
			prefix: "ses_",
			newID: func() (string, error) {
				id, err := domain.NewSessionID()
				return id.String(), err
			},
			parseID: func(raw string) (string, error) {
				id, err := domain.ParseSessionID(raw)
				return id.String(), err
			},
		},
		{
			name:   "command",
			prefix: "cmd_",
			newID: func() (string, error) {
				id, err := domain.NewCommandID()
				return id.String(), err
			},
			parseID: func(raw string) (string, error) {
				id, err := domain.ParseCommandID(raw)
				return id.String(), err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.newID()
			if err != nil {
				t.Fatalf("new ID: %v", err)
			}
			if !strings.HasPrefix(got, tt.prefix) {
				t.Errorf("ID = %q, want prefix %q", got, tt.prefix)
			}
			if len(got) != len(tt.prefix)+32 {
				t.Errorf("ID length = %d, want %d", len(got), len(tt.prefix)+32)
			}
			parsed, err := tt.parseID(got)
			if err != nil {
				t.Fatalf("parse generated ID: %v", err)
			}
			if parsed != got {
				t.Errorf("parsed ID = %q, want %q", parsed, got)
			}
		})
	}
}

func TestParseACPSessionID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{name: "accepts agent opaque identifier", raw: "agent-session:42"},
		{name: "accepts punctuation used by agents", raw: "session_1-2.3"},
		{name: "rejects empty identifier", wantErr: true},
		{name: "rejects whitespace", raw: "session id", wantErr: true},
		{name: "rejects control character", raw: "session\n1", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := domain.ParseACPSessionID(tt.raw)

			if tt.wantErr {
				if !errors.Is(err, domain.ErrInvalidID) {
					t.Fatalf("error = %v, want errors.Is(..., ErrInvalidID)", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if got.String() != tt.raw {
				t.Errorf("ID = %q, want %q", got, tt.raw)
			}
		})
	}
}
