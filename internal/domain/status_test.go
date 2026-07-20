package domain_test

import (
	"errors"
	"testing"

	"acp2api/internal/domain"
)

func TestStatusParsers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		parse func(string) error
		raw   string
		valid bool
	}{
		{
			name: "runtime running",
			parse: func(raw string) error {
				_, err := domain.ParseRuntimeStatus(raw)
				return err
			},
			raw:   domain.RuntimeStatusRunning.String(),
			valid: true,
		},
		{
			name: "session active",
			parse: func(raw string) error {
				_, err := domain.ParseSessionStatus(raw)
				return err
			},
			raw:   domain.SessionStatusActive.String(),
			valid: true,
		},
		{
			name: "command succeeded",
			parse: func(raw string) error {
				_, err := domain.ParseCommandStatus(raw)
				return err
			},
			raw:   domain.CommandStatusSucceeded.String(),
			valid: true,
		},
		{
			name: "rejects unknown runtime",
			parse: func(raw string) error {
				_, err := domain.ParseRuntimeStatus(raw)
				return err
			},
			raw: "unknown",
		},
		{
			name: "rejects blank session",
			parse: func(raw string) error {
				_, err := domain.ParseSessionStatus(raw)
				return err
			},
		},
		{
			name: "rejects unknown command",
			parse: func(raw string) error {
				_, err := domain.ParseCommandStatus(raw)
				return err
			},
			raw: "pending",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.parse(test.raw)
			if test.valid && err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !test.valid && !errors.Is(err, domain.ErrInvalidStatus) {
				t.Fatalf("error = %v, want ErrInvalidStatus", err)
			}
		})
	}
}
