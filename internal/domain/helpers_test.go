package domain_test

import (
	"strings"
	"testing"

	"acp2api/internal/domain"
)

func mustWorkspaceID(t *testing.T) domain.WorkspaceID {
	t.Helper()
	id, err := domain.ParseWorkspaceID("ws_" + strings.Repeat("a", 32))
	if err != nil {
		t.Fatalf("parse workspace ID: %v", err)
	}
	return id
}

func mustRuntimeID(t *testing.T) domain.RuntimeID {
	t.Helper()
	id, err := domain.ParseRuntimeID("rt_" + strings.Repeat("b", 32))
	if err != nil {
		t.Fatalf("parse runtime ID: %v", err)
	}
	return id
}

func mustSessionID(t *testing.T) domain.SessionID {
	t.Helper()
	id, err := domain.ParseSessionID("ses_" + strings.Repeat("c", 32))
	if err != nil {
		t.Fatalf("parse session ID: %v", err)
	}
	return id
}

func mustCommandID(t *testing.T) domain.CommandID {
	t.Helper()
	id, err := domain.ParseCommandID("cmd_" + strings.Repeat("d", 32))
	if err != nil {
		t.Fatalf("parse command ID: %v", err)
	}
	return id
}

func mustACPSessionID(t *testing.T) domain.ACPSessionID {
	t.Helper()
	id, err := domain.ParseACPSessionID("agent-session:42")
	if err != nil {
		t.Fatalf("parse ACP session ID: %v", err)
	}
	return id
}
