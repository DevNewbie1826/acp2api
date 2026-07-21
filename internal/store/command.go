package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"acp2api/internal/domain"
)

type CommandResult struct {
	Command        domain.Command
	ResponseStatus int
	Response       json.RawMessage
	Existing       bool
}

func (s *Store) BeginCommand(ctx context.Context, command domain.Command) (CommandResult, error) {
	transaction, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return CommandResult{}, fmt.Errorf("begin command: %w", err)
	}
	defer func() { _ = transaction.Rollback() }()

	existing, found, err := readCommandByKeyTx(ctx, transaction, command.SessionID(), command.IdempotencyKey())
	if err != nil {
		return CommandResult{}, err
	}
	if found {
		if existing.Command.RequestHash() != command.RequestHash() {
			return CommandResult{}, fmt.Errorf("%w: idempotency key reused with a different request", domain.ErrConflict)
		}
		existing.Existing = true
		if err := transaction.Commit(); err != nil {
			return CommandResult{}, fmt.Errorf("commit existing command read: %w", err)
		}
		return existing, nil
	}
	if deleted, err := tombstonedTx(ctx, transaction, command.SessionID()); err != nil {
		return CommandResult{}, err
	} else if deleted {
		return CommandResult{}, fmt.Errorf("%w: session %s", domain.ErrDeleted, command.SessionID())
	}

	if command.Kind() == domain.CommandKindPrompt {
		var active int
		if err := transaction.QueryRowContext(
			ctx, `
SELECT COUNT(*) FROM commands
WHERE session_id = ? AND kind = ? AND state IN (?, ?, ?)`,
			command.SessionID().String(),
			domain.CommandKindPrompt.String(),
			domain.CommandStatusQueued.String(),
			domain.CommandStatusDispatching.String(),
			domain.CommandStatusRunning.String(),
		).Scan(&active); err != nil {
			return CommandResult{}, fmt.Errorf("count active commands: %w", err)
		}
		if active > 0 {
			return CommandResult{}, fmt.Errorf("%w: session has an active prompt", domain.ErrBusy)
		}
	}

	_, err = transaction.ExecContext(
		ctx, `
INSERT INTO commands (
  id, session_id, kind, idempotency_key, request_hash, state, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		command.ID().String(),
		command.SessionID().String(),
		command.Kind().String(),
		command.IdempotencyKey(),
		command.RequestHash(),
		command.Status().String(),
		unixMillis(command.CreatedAt()),
		unixMillis(command.UpdatedAt()),
	)
	if err != nil {
		return CommandResult{}, translateConstraint(err, "create command")
	}
	if err := transaction.Commit(); err != nil {
		return CommandResult{}, fmt.Errorf("commit command: %w", err)
	}
	return CommandResult{Command: command}, nil
}

func (s *Store) UpdateCommand(ctx context.Context, command domain.Command, status int, response json.RawMessage) error {
	result, err := s.db.ExecContext(
		ctx, `
UPDATE commands
SET state = ?, response_status = ?, response_json = ?, updated_at = ?
WHERE id = ?`,
		command.Status().String(),
		status,
		response,
		unixMillis(command.UpdatedAt()),
		command.ID().String(),
	)
	if err != nil {
		return fmt.Errorf("update command: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("command update rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: command %s", domain.ErrNotFound, command.ID())
	}
	return nil
}

func (s *Store) GetCommand(ctx context.Context, id domain.CommandID) (CommandResult, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, session_id, kind, idempotency_key, request_hash, state,
       response_status, response_json, created_at, updated_at
FROM commands WHERE id = ?`, id.String())
	return scanCommand(row)
}

func (s *Store) GetCommandByKey(ctx context.Context, sessionID domain.SessionID, key string) (CommandResult, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, session_id, kind, idempotency_key, request_hash, state,
       response_status, response_json, created_at, updated_at
FROM commands WHERE session_id = ? AND idempotency_key = ?`, sessionID.String(), key)
	return scanCommand(row)
}

func (s *Store) MarkUnfinishedCommandsRecoveryRequired(ctx context.Context) (int64, error) {
	now := unixMillis(s.now())
	result, err := s.db.ExecContext(
		ctx, `
UPDATE commands
SET state = ?, response_status = ?, updated_at = ?
WHERE state IN (?, ?, ?)`,
		domain.CommandStatusRecoveryRequired.String(),
		409,
		now,
		domain.CommandStatusQueued.String(),
		domain.CommandStatusDispatching.String(),
		domain.CommandStatusRunning.String(),
	)
	if err != nil {
		return 0, fmt.Errorf("mark unfinished commands recovery required: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("unfinished command rows: %w", err)
	}
	return changed, nil
}

func (s *Store) MarkCommandRecoveryRequired(ctx context.Context, id domain.CommandID) error {
	result, err := s.db.ExecContext(
		ctx, `
UPDATE commands
SET state = ?, response_status = ?, updated_at = ?
WHERE id = ? AND state IN (?, ?, ?)`,
		domain.CommandStatusRecoveryRequired.String(),
		409,
		unixMillis(s.now()),
		id.String(),
		domain.CommandStatusQueued.String(),
		domain.CommandStatusDispatching.String(),
		domain.CommandStatusRunning.String(),
	)
	if err != nil {
		return fmt.Errorf("mark command recovery required: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("recovery command rows: %w", err)
	}
	if changed == 0 {
		return fmt.Errorf("%w: command %s", domain.ErrNotFound, id)
	}
	return nil
}

func readCommandByKeyTx(ctx context.Context, transaction *sql.Tx, sessionID domain.SessionID, key string) (CommandResult, bool, error) {
	row := transaction.QueryRowContext(ctx, `
SELECT id, session_id, kind, idempotency_key, request_hash, state,
       response_status, response_json, created_at, updated_at
FROM commands WHERE session_id = ? AND idempotency_key = ?`, sessionID.String(), key)
	result, err := scanCommand(row)
	if errors.Is(err, domain.ErrNotFound) {
		return CommandResult{}, false, nil
	}
	if err != nil {
		return CommandResult{}, false, err
	}
	return result, true, nil
}

func scanCommand(scanner rowScanner) (CommandResult, error) {
	var rawID, rawSessionID, rawKind, key, requestHash, rawStatus string
	var responseStatus sql.NullInt64
	var response []byte
	var createdAt, updatedAt int64
	if err := scanner.Scan(
		&rawID,
		&rawSessionID,
		&rawKind,
		&key,
		&requestHash,
		&rawStatus,
		&responseStatus,
		&response,
		&createdAt,
		&updatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return CommandResult{}, fmt.Errorf("%w: command", domain.ErrNotFound)
		}
		return CommandResult{}, fmt.Errorf("scan command: %w", err)
	}
	id, err := domain.ParseCommandID(rawID)
	if err != nil {
		return CommandResult{}, err
	}
	sessionID, err := domain.ParseSessionID(rawSessionID)
	if err != nil {
		return CommandResult{}, err
	}
	kind, err := domain.ParseCommandKind(rawKind)
	if err != nil {
		return CommandResult{}, err
	}
	state, err := domain.ParseCommandStatus(rawStatus)
	if err != nil {
		return CommandResult{}, err
	}
	command, err := domain.NewCommand(id, sessionID, kind, state, key, requestHash, fromUnixMillis(createdAt), fromUnixMillis(updatedAt))
	if err != nil {
		return CommandResult{}, err
	}
	result := CommandResult{Command: command, Response: response}
	if responseStatus.Valid {
		result.ResponseStatus = int(responseStatus.Int64)
	}
	return result, nil
}
