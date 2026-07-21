package bridge

import (
	"context"

	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

func (m *Manager) GetSession(ctx context.Context, id domain.SessionID) (Snapshot, error) {
	value, projection, err := m.store.GetSessionSnapshot(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Session: value, Projection: projection}, nil
}

func (m *Manager) ListSessions(ctx context.Context, filter store.SessionFilter) ([]domain.Session, error) {
	return m.store.ListSessions(ctx, filter)
}

func (m *Manager) EventsAfter(ctx context.Context, id domain.SessionID, revision uint64) ([]session.Event, bool, error) {
	return m.store.EventsAfter(ctx, id, revision)
}

func (m *Manager) Subscribe(id domain.SessionID) (<-chan session.Event, func(), error) {
	return m.hub.Subscribe(id)
}

// ListSessionSnapshots returns live sessions matching filter together with
// their projections in a single store read.
func (m *Manager) ListSessionSnapshots(ctx context.Context, filter store.SessionFilter) ([]Snapshot, error) {
	values, err := m.store.ListSessionSnapshots(ctx, filter)
	if err != nil {
		return nil, err
	}
	snapshots := make([]Snapshot, len(values))
	for index, value := range values {
		snapshots[index] = Snapshot{Session: value.Session, Projection: value.Projection}
	}
	return snapshots, nil
}
