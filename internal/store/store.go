package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"acp2api/internal/clock"
)

const schema = `
CREATE TABLE IF NOT EXISTS workspaces (
  id TEXT PRIMARY KEY,
  root_path TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  deleted_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS workspaces_active_path_idx
  ON workspaces(root_path) WHERE deleted_at IS NULL;
CREATE TABLE IF NOT EXISTS runtimes (
  id TEXT PRIMARY KEY,
  command TEXT NOT NULL,
  args_json BLOB NOT NULL,
  capabilities_json BLOB NOT NULL,
  state TEXT NOT NULL,
  generation INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  deleted_at INTEGER
);
CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE RESTRICT,
  runtime_id TEXT NOT NULL REFERENCES runtimes(id) ON DELETE RESTRICT,
  acp_session_id TEXT NOT NULL,
  state TEXT NOT NULL,
  revision INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  deleted_at INTEGER,
  UNIQUE(runtime_id, acp_session_id)
);
CREATE INDEX IF NOT EXISTS sessions_workspace_runtime_idx ON sessions(workspace_id, runtime_id);
CREATE INDEX IF NOT EXISTS sessions_runtime_idx ON sessions(runtime_id);
CREATE TABLE IF NOT EXISTS session_events (
  session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
  revision INTEGER NOT NULL,
  type TEXT NOT NULL,
  payload_json BLOB NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY(session_id, revision)
);
CREATE TABLE IF NOT EXISTS session_projection (
  session_id TEXT PRIMARY KEY REFERENCES sessions(id) ON DELETE RESTRICT,
  projection_json BLOB NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS commands (
  id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
  kind TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  state TEXT NOT NULL,
  response_status INTEGER,
  response_json BLOB,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE(session_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS commands_active_prompt_idx
  ON commands(session_id)
  WHERE kind = 'prompt' AND state IN ('queued', 'dispatching', 'running');
CREATE TABLE IF NOT EXISTS tombstones (
  session_id TEXT PRIMARY KEY REFERENCES sessions(id) ON DELETE RESTRICT,
  delete_command_id TEXT,
  deleted_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS delete_receipts (
  session_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  response_status INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY(session_id, idempotency_key)
);
`

type Store struct {
	db    *sql.DB
	clock clock.Clock
	// testReplayHook, when set, runs inside EventsAfter after the liveness
	// preflight and before the replay transaction. Tests use it to force the
	// hard-delete-during-replay window deterministically.
	testReplayHook func()
}

func Open(ctx context.Context, path string, source clock.Clock) (*Store, error) {
	if source == nil {
		return nil, errors.New("store clock is required")
	}
	if err := validateDatabasePath(path); err != nil {
		return nil, err
	}
	database, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open SQLite: %w", err)
	}
	database.SetMaxOpenConns(1)
	database.SetMaxIdleConns(1)

	store := &Store{db: database, clock: source}
	if err := store.configure(ctx); err != nil {
		_ = database.Close()
		return nil, err
	}
	if err := store.migrate(ctx); err != nil {
		_ = database.Close()
		return nil, err
	}
	if err := restrictDatabasePermissions(path); err != nil {
		_ = database.Close()
		return nil, err
	}
	return store, nil
}

func validateDatabasePath(path string) error {
	if path == ":memory:" {
		return nil
	}
	if strings.HasPrefix(path, "file:") {
		return errors.New("SQLite URI paths are not supported")
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect SQLite path: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("SQLite path must not be a symlink")
	}
	return nil
}

func restrictDatabasePermissions(path string) error {
	if path == ":memory:" {
		return nil
	}
	for _, candidate := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Chmod(candidate, 0o600); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("restrict SQLite permissions for %s: %w", candidate, err)
		}
	}
	return nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) now() time.Time {
	return s.clock.Now().UTC()
}

func (s *Store) configure(ctx context.Context) error {
	for _, statement := range []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA foreign_keys = ON",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA synchronous = FULL",
	} {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("configure SQLite %q: %w", statement, err)
		}
	}
	return nil
}

func (s *Store) migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("migrate SQLite: %w", err)
	}
	return nil
}

func unixMillis(value time.Time) int64 {
	return value.UTC().UnixMilli()
}

func fromUnixMillis(value int64) time.Time {
	return time.UnixMilli(value).UTC()
}
