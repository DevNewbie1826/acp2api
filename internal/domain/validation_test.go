package domain_test

import (
	"errors"
	"testing"
	"time"

	"acp2api/internal/domain"
)

func TestDomainValuesRejectInvalidInput(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		name string
		run  func() error
		want error
	}{
		{
			name: "blank workspace root",
			run: func() error {
				_, err := domain.NewWorkspace(mustWorkspaceID(t), "  ", now, now)
				return err
			},
			want: domain.ErrInvalidWorkspace,
		},
		{
			name: "unknown runtime status",
			run: func() error {
				_, err := domain.NewRuntime(mustRuntimeID(t), "fakeacp", nil, "unknown", 0, now, now)
				return err
			},
			want: domain.ErrInvalidStatus,
		},
		{
			name: "invalid ACP session ID",
			run: func() error {
				_, err := domain.NewSession(
					mustSessionID(t),
					mustWorkspaceID(t),
					mustRuntimeID(t),
					"not valid",
					domain.SessionStatusCreating,
					0,
					now,
					now,
				)
				return err
			},
			want: domain.ErrInvalidID,
		},
		{
			name: "unordered command timestamps",
			run: func() error {
				_, err := domain.NewCommand(
					mustCommandID(t),
					mustSessionID(t),
					domain.CommandKindPrompt,
					domain.CommandStatusQueued,
					"request-1",
					"hash-1",
					now,
					now.Add(-time.Second),
				)
				return err
			},
			want: domain.ErrInvalidTimestamp,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.run(); !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}
