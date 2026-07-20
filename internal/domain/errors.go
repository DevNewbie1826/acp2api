package domain

import (
	"errors"
	"fmt"
)

var (
	ErrInvalidID        = errors.New("invalid identifier")
	ErrInvalidStatus    = errors.New("invalid status")
	ErrInvalidTimestamp = errors.New("invalid timestamp")
	ErrInvalidWorkspace = errors.New("invalid workspace")
	ErrInvalidRuntime   = errors.New("invalid runtime")
	ErrInvalidSession   = errors.New("invalid session")
	ErrInvalidCommand   = errors.New("invalid command")
	ErrNotFound         = errors.New("not found")
	ErrConflict         = errors.New("conflict")
	ErrUnsupported      = errors.New("unsupported")
	ErrBusy             = errors.New("busy")
	ErrDeleted          = errors.New("deleted")
)

type ValidationError struct {
	Field  string
	Value  string
	Reason string
	Err    error
}

func (e *ValidationError) Error() string {
	if e.Value == "" {
		return fmt.Sprintf("%s: %s", e.Field, e.Reason)
	}
	return fmt.Sprintf("%s %q: %s", e.Field, e.Value, e.Reason)
}

func (e *ValidationError) Unwrap() error {
	return e.Err
}

func invalid(field, value, reason string, err error) error {
	return &ValidationError{
		Field:  field,
		Value:  value,
		Reason: reason,
		Err:    err,
	}
}
