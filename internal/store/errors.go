package store

import (
	"errors"
	"fmt"
	"strings"

	"acp2api/internal/domain"
)

func translateConstraint(err error, operation string) error {
	message := err.Error()
	switch {
	case strings.Contains(message, "UNIQUE constraint failed"):
		return fmt.Errorf("%s: %w", operation, domain.ErrConflict)
	case strings.Contains(message, "FOREIGN KEY constraint failed"):
		return fmt.Errorf("%s: %w", operation, domain.ErrNotFound)
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrNotFound):
		return err
	default:
		return fmt.Errorf("%s: %w", operation, err)
	}
}
