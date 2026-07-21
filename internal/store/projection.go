package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

func loadProjectionTx(ctx context.Context, transaction *sql.Tx, id domain.SessionID) (session.Projection, error) {
	var encoded []byte
	if err := transaction.QueryRowContext(ctx, `SELECT projection_json FROM session_projection WHERE session_id = ?`, id.String()).Scan(&encoded); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return session.Projection{}, fmt.Errorf("%w: session %s", domain.ErrNotFound, id)
		}
		return session.Projection{}, fmt.Errorf("read projection: %w", err)
	}
	var projection session.Projection
	if err := json.Unmarshal(encoded, &projection); err != nil {
		return session.Projection{}, fmt.Errorf("decode projection: %w", err)
	}
	return projection, nil
}

func tombstonedTx(ctx context.Context, transaction *sql.Tx, id domain.SessionID) (bool, error) {
	var exists int
	err := transaction.QueryRowContext(ctx, `SELECT 1 FROM tombstones WHERE session_id = ?`, id.String()).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read tombstone: %w", err)
	}
	return true, nil
}
