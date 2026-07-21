package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"acp2api/internal/domain"
)

func (s *Store) CreateRuntime(ctx context.Context, runtime domain.Runtime) error {
	args, err := json.Marshal(runtime.Args())
	if err != nil {
		return fmt.Errorf("encode runtime args: %w", err)
	}
	capabilities, err := json.Marshal(runtime.Capabilities())
	if err != nil {
		return fmt.Errorf("encode runtime capabilities: %w", err)
	}
	_, err = s.db.ExecContext(
		ctx, `
INSERT INTO runtimes (id, command, args_json, capabilities_json, state, generation, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		runtime.ID().String(),
		runtime.Command(),
		args,
		capabilities,
		runtime.Status().String(),
		runtime.Generation(),
		unixMillis(runtime.CreatedAt()),
		unixMillis(runtime.UpdatedAt()),
	)
	if err != nil {
		return translateConstraint(err, "create runtime")
	}
	return nil
}

func (s *Store) GetRuntime(ctx context.Context, id domain.RuntimeID) (domain.Runtime, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, command, args_json, capabilities_json, state, generation, created_at, updated_at
FROM runtimes WHERE id = ? AND deleted_at IS NULL`, id.String())
	return scanRuntime(row)
}

func (s *Store) ListRuntimes(ctx context.Context) ([]domain.Runtime, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, command, args_json, capabilities_json, state, generation, created_at, updated_at
FROM runtimes WHERE deleted_at IS NULL ORDER BY created_at, id`)
	if err != nil {
		return nil, fmt.Errorf("list runtimes: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var runtimes []domain.Runtime
	for rows.Next() {
		runtime, err := scanRuntime(rows)
		if err != nil {
			return nil, err
		}
		runtimes = append(runtimes, runtime)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runtimes: %w", err)
	}
	return runtimes, nil
}

func (s *Store) UpdateRuntime(ctx context.Context, runtime domain.Runtime) error {
	args, err := json.Marshal(runtime.Args())
	if err != nil {
		return fmt.Errorf("encode runtime args: %w", err)
	}
	capabilities, err := json.Marshal(runtime.Capabilities())
	if err != nil {
		return fmt.Errorf("encode runtime capabilities: %w", err)
	}
	result, err := s.db.ExecContext(
		ctx, `
UPDATE runtimes
SET args_json = ?, capabilities_json = ?, state = ?, generation = ?, updated_at = ?
WHERE id = ? AND deleted_at IS NULL`,
		args,
		capabilities,
		runtime.Status().String(),
		runtime.Generation(),
		unixMillis(runtime.UpdatedAt()),
		runtime.ID().String(),
	)
	if err != nil {
		return fmt.Errorf("update runtime: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("runtime update rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: runtime %s", domain.ErrNotFound, runtime.ID())
	}
	return nil
}

func (s *Store) DeleteRuntime(ctx context.Context, id domain.RuntimeID) error {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin runtime deletion: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	var activeSessions int
	if err := transaction.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sessions WHERE runtime_id = ? AND deleted_at IS NULL`, id.String()).Scan(&activeSessions); err != nil {
		return fmt.Errorf("count runtime sessions: %w", err)
	}
	if activeSessions > 0 {
		return fmt.Errorf("%w: runtime has active sessions", domain.ErrConflict)
	}
	now := unixMillis(s.now())
	result, err := transaction.ExecContext(ctx, `
UPDATE runtimes SET deleted_at = ?, updated_at = ? WHERE id = ? AND deleted_at IS NULL`, now, now, id.String())
	if err != nil {
		return fmt.Errorf("delete runtime: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("runtime deletion rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: runtime %s", domain.ErrNotFound, id)
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("commit runtime deletion: %w", err)
	}
	return nil
}

func scanRuntime(scanner rowScanner) (domain.Runtime, error) {
	var rawID, command, state string
	var argsJSON, capabilitiesJSON []byte
	var generation uint64
	var createdAt, updatedAt int64
	if err := scanner.Scan(&rawID, &command, &argsJSON, &capabilitiesJSON, &state, &generation, &createdAt, &updatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Runtime{}, fmt.Errorf("%w: runtime", domain.ErrNotFound)
		}
		return domain.Runtime{}, fmt.Errorf("scan runtime: %w", err)
	}
	var args []string
	if err := json.Unmarshal(argsJSON, &args); err != nil {
		return domain.Runtime{}, fmt.Errorf("decode runtime args: %w", err)
	}
	var capabilities domain.Capabilities
	if err := json.Unmarshal(capabilitiesJSON, &capabilities); err != nil {
		return domain.Runtime{}, fmt.Errorf("decode runtime capabilities: %w", err)
	}
	id, err := domain.ParseRuntimeID(rawID)
	if err != nil {
		return domain.Runtime{}, fmt.Errorf("read runtime ID: %w", err)
	}
	status, err := domain.ParseRuntimeStatus(state)
	if err != nil {
		return domain.Runtime{}, fmt.Errorf("read runtime status: %w", err)
	}
	runtime, err := domain.NewRuntime(id, command, args, status, generation, fromUnixMillis(createdAt), fromUnixMillis(updatedAt))
	if err != nil {
		return domain.Runtime{}, fmt.Errorf("rehydrate runtime: %w", err)
	}
	return runtime.WithCapabilities(capabilities, runtime.UpdatedAt())
}
