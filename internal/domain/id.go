package domain

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"unicode"
)

const idTokenLength = 32

type (
	WorkspaceID  string
	RuntimeID    string
	SessionID    string
	CommandID    string
	ACPSessionID string
)

func NewWorkspaceID() (WorkspaceID, error) {
	raw, err := newPrefixedID("ws_")
	return WorkspaceID(raw), err
}

func NewRuntimeID() (RuntimeID, error) {
	raw, err := newPrefixedID("rt_")
	return RuntimeID(raw), err
}

func NewSessionID() (SessionID, error) {
	raw, err := newPrefixedID("ses_")
	return SessionID(raw), err
}

func NewCommandID() (CommandID, error) {
	raw, err := newPrefixedID("cmd_")
	return CommandID(raw), err
}

func ParseWorkspaceID(raw string) (WorkspaceID, error) {
	return parseWorkspaceID(raw)
}

func ParseRuntimeID(raw string) (RuntimeID, error) {
	return parseRuntimeID(raw)
}

func ParseSessionID(raw string) (SessionID, error) {
	return parseSessionID(raw)
}

func ParseCommandID(raw string) (CommandID, error) {
	return parseCommandID(raw)
}

func ParseACPSessionID(raw string) (ACPSessionID, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", invalid("acp session id", raw, "must not be blank or padded", ErrInvalidID)
	}
	if strings.ContainsFunc(raw, unicode.IsControl) || strings.ContainsFunc(raw, unicode.IsSpace) {
		return "", invalid("acp session id", raw, "must not contain whitespace or control characters", ErrInvalidID)
	}
	return ACPSessionID(raw), nil
}

func (id WorkspaceID) String() string  { return string(id) }
func (id RuntimeID) String() string    { return string(id) }
func (id SessionID) String() string    { return string(id) }
func (id CommandID) String() string    { return string(id) }
func (id ACPSessionID) String() string { return string(id) }

func parseWorkspaceID(raw string) (WorkspaceID, error) {
	if err := validatePrefixedID(raw, "ws_"); err != nil {
		return "", err
	}
	return WorkspaceID(raw), nil
}

func parseRuntimeID(raw string) (RuntimeID, error) {
	if err := validatePrefixedID(raw, "rt_"); err != nil {
		return "", err
	}
	return RuntimeID(raw), nil
}

func parseSessionID(raw string) (SessionID, error) {
	if err := validatePrefixedID(raw, "ses_"); err != nil {
		return "", err
	}
	return SessionID(raw), nil
}

func parseCommandID(raw string) (CommandID, error) {
	if err := validatePrefixedID(raw, "cmd_"); err != nil {
		return "", err
	}
	return CommandID(raw), nil
}

func newPrefixedID(prefix string) (string, error) {
	bytes := make([]byte, idTokenLength/2)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(bytes), nil
}

func validatePrefixedID(raw, prefix string) error {
	if !strings.HasPrefix(raw, prefix) || len(raw) != len(prefix)+idTokenLength {
		return invalid("identifier", raw, "must have the expected prefix and token length", ErrInvalidID)
	}
	for _, character := range raw[len(prefix):] {
		if !(character >= '0' && character <= '9') && !(character >= 'a' && character <= 'f') {
			return invalid("identifier", raw, "token must be lowercase hexadecimal", ErrInvalidID)
		}
	}
	return nil
}
