package domain_test

import (
	"errors"
	"testing"

	"acp2api/internal/domain"
)

func TestStatusParsers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		parse   func(string) (string, error)
		raw     string
		want    string
		wantErr error
	}{
		{
			name: "runtime running",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseRuntimeStatus(raw)
				return status.String(), err
			},
			raw:  domain.RuntimeStatusRunning.String(),
			want: "running",
		},
		{
			name: "session active",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseSessionStatus(raw)
				return status.String(), err
			},
			raw:  domain.SessionStatusActive.String(),
			want: "active",
		},
		{
			name: "command succeeded",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseCommandStatus(raw)
				return status.String(), err
			},
			raw:  domain.CommandStatusSucceeded.String(),
			want: "succeeded",
		},
		{
			name: "command kind prompt",
			parse: func(raw string) (string, error) {
				kind, err := domain.ParseCommandKind(raw)
				return kind.String(), err
			},
			raw:  domain.CommandKindPrompt.String(),
			want: "prompt",
		},
		{
			name: "rejects unknown runtime",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseRuntimeStatus(raw)
				return status.String(), err
			},
			raw:     "unknown",
			wantErr: domain.ErrInvalidStatus,
		},
		{
			name: "rejects blank session",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseSessionStatus(raw)
				return status.String(), err
			},
			wantErr: domain.ErrInvalidStatus,
		},
		{
			name: "rejects unknown command",
			parse: func(raw string) (string, error) {
				status, err := domain.ParseCommandStatus(raw)
				return status.String(), err
			},
			raw:     "pending",
			wantErr: domain.ErrInvalidStatus,
		},
		{
			name: "rejects unknown command kind",
			parse: func(raw string) (string, error) {
				kind, err := domain.ParseCommandKind(raw)
				return kind.String(), err
			},
			raw:     "restart",
			wantErr: domain.ErrInvalidCommand,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := test.parse(test.raw)
			if test.wantErr != nil {
				if !errors.Is(err, test.wantErr) {
					t.Fatalf("error = %v, want errors.Is(..., %v)", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if got != test.want {
				t.Fatalf("parsed = %q, want %q", got, test.want)
			}
		})
	}
}
