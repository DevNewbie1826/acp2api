package store_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"acp2api/internal/clock"
	"acp2api/internal/domain"
	"acp2api/internal/session"
	"acp2api/internal/store"
)

// snapshotFixture seeds two workspaces, two runtimes, and four sessions (one
// tombstoned) so the list query can be exercised across workspace/runtime
// filters, ordering, projection joins, and tombstone exclusion.
type snapshotFixture struct {
	database      *store.Store
	workspace     domain.Workspace
	other         domain.Workspace
	runtime       domain.Runtime
	secondRuntime domain.Runtime
	first         domain.Session
	second        domain.Session
	third         domain.Session
}

func newSnapshotFixture(t *testing.T) snapshotFixture {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	database, err := store.Open(ctx, ":memory:", clock.FixedClock{Time: now})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	workspace := newWorkspaceValue(t, "ws_"+strings.Repeat("a", 32), "/work/one", now)
	other := newWorkspaceValue(t, "ws_"+strings.Repeat("b", 32), "/work/two", now)
	for _, value := range []domain.Workspace{workspace, other} {
		if err := database.CreateWorkspace(ctx, value); err != nil {
			t.Fatalf("create workspace: %v", err)
		}
	}
	runtime := newRuntimeValue(t, "rt_"+strings.Repeat("c", 32), now)
	secondRuntime := newRuntimeValue(t, "rt_"+strings.Repeat("d", 32), now)
	for _, value := range []domain.Runtime{runtime, secondRuntime} {
		if err := database.CreateRuntime(ctx, value); err != nil {
			t.Fatalf("create runtime: %v", err)
		}
	}

	newSession := func(token string, workspaceID domain.WorkspaceID, runtimeID domain.RuntimeID) domain.Session {
		value := newSessionValue(t, "ses_"+strings.Repeat(token, 32), workspaceID, runtimeID, now)
		if err := database.CreateSession(ctx, value, session.EmptyProjection()); err != nil {
			t.Fatalf("create session: %v", err)
		}
		return value
	}
	first := newSession("d", workspace.ID(), runtime.ID())
	second := newSession("e", workspace.ID(), runtime.ID())
	deleted := newSession("f", other.ID(), runtime.ID())
	third := newSession("7", other.ID(), secondRuntime.ID())

	// Advance first's projection so the join must return the updated row.
	if _, _, err := database.AppendEvent(ctx, first.ID(), session.EventMessage, raw(t, map[string]string{"id": "m1", "role": "user", "content": "hello"})); err != nil {
		t.Fatalf("append event: %v", err)
	}
	// Tombstone deleted so the list must exclude it.
	if _, err := database.TombstoneSession(ctx, deleted.ID(), nil); err != nil {
		t.Fatalf("tombstone session: %v", err)
	}

	return snapshotFixture{
		database:      database,
		workspace:     workspace,
		other:         other,
		runtime:       runtime,
		secondRuntime: secondRuntime,
		first:         first,
		second:        second,
		third:         third,
	}
}

func TestListSessionSnapshotsJoinsProjectionsAndFilters(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fixture := newSnapshotFixture(t)

	snapshots, err := fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(snapshots) != 3 {
		t.Fatalf("snapshot count = %d, want 3 (tombstoned excluded)", len(snapshots))
	}

	// All sessions share the fixed-clock timestamp, so ordering falls to id:
	// third (ses_7…) precedes first (ses_d…) precedes second (ses_e…).
	if snapshots[0].Session.ID() != fixture.third.ID() || snapshots[1].Session.ID() != fixture.first.ID() || snapshots[2].Session.ID() != fixture.second.ID() {
		t.Fatalf("order = [%s, %s, %s], want [%s, %s, %s]", snapshots[0].Session.ID(), snapshots[1].Session.ID(), snapshots[2].Session.ID(), fixture.third.ID(), fixture.first.ID(), fixture.second.ID())
	}

	// The join must surface the advanced projection, not a stale empty one.
	if snapshots[1].Projection.Revision != 1 {
		t.Fatalf("first projection revision = %d, want 1", snapshots[1].Projection.Revision)
	}
	if len(snapshots[1].Projection.Messages) != 1 {
		t.Fatalf("first projection messages = %d, want 1", len(snapshots[1].Projection.Messages))
	}
	if snapshots[2].Projection.Revision != 0 {
		t.Fatalf("second projection revision = %d, want 0", snapshots[2].Projection.Revision)
	}
}

func TestListSessionSnapshotsHonorsWorkspaceFilter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fixture := newSnapshotFixture(t)

	workspaceID := fixture.workspace.ID()
	snapshots, err := fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{WorkspaceID: &workspaceID})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(snapshots) != 2 {
		t.Fatalf("snapshot count = %d, want 2", len(snapshots))
	}

	otherID := fixture.other.ID()
	snapshots, err = fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{WorkspaceID: &otherID})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	// The tombstoned session is excluded; only third remains in other.
	if len(snapshots) != 1 {
		t.Fatalf("snapshot count = %d, want 1", len(snapshots))
	}
	if snapshots[0].Session.ID() != fixture.third.ID() {
		t.Fatalf("snapshot = %s, want %s", snapshots[0].Session.ID(), fixture.third.ID())
	}
}

func TestListSessionSnapshotsHonorsRuntimeFilter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fixture := newSnapshotFixture(t)

	runtimeID := fixture.runtime.ID()
	snapshots, err := fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{RuntimeID: &runtimeID})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(snapshots) != 2 {
		t.Fatalf("snapshot count = %d, want 2", len(snapshots))
	}
	for i, snapshot := range snapshots {
		if snapshot.Session.RuntimeID() != runtimeID {
			t.Fatalf("snapshots[%d] runtime = %s, want %s", i, snapshot.Session.RuntimeID(), runtimeID)
		}
	}

	secondRuntimeID := fixture.secondRuntime.ID()
	snapshots, err = fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{RuntimeID: &secondRuntimeID})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(snapshots) != 1 {
		t.Fatalf("snapshot count = %d, want 1", len(snapshots))
	}
	if snapshots[0].Session.ID() != fixture.third.ID() {
		t.Fatalf("snapshot = %s, want %s", snapshots[0].Session.ID(), fixture.third.ID())
	}

	// Combined workspace + runtime filter narrows to the single matching session.
	otherID := fixture.other.ID()
	snapshots, err = fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{WorkspaceID: &otherID, RuntimeID: &secondRuntimeID})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(snapshots) != 1 {
		t.Fatalf("snapshot count = %d, want 1", len(snapshots))
	}
	if snapshots[0].Session.ID() != fixture.third.ID() {
		t.Fatalf("snapshot = %s, want %s", snapshots[0].Session.ID(), fixture.third.ID())
	}

	// No session matches the first workspace on the second runtime.
	workspaceID := fixture.workspace.ID()
	snapshots, err = fixture.database.ListSessionSnapshots(ctx, store.SessionFilter{WorkspaceID: &workspaceID, RuntimeID: &secondRuntimeID})
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	if len(snapshots) != 0 {
		t.Fatalf("snapshot count = %d, want 0", len(snapshots))
	}
}

func newWorkspaceValue(t *testing.T, rawID string, rootPath string, now time.Time) domain.Workspace {
	t.Helper()
	id, err := domain.ParseWorkspaceID(rawID)
	if err != nil {
		t.Fatalf("workspace ID: %v", err)
	}
	value, err := domain.NewWorkspace(id, rootPath, now, now)
	if err != nil {
		t.Fatalf("workspace: %v", err)
	}
	return value
}

func newRuntimeValue(t *testing.T, rawID string, now time.Time) domain.Runtime {
	t.Helper()
	id, err := domain.ParseRuntimeID(rawID)
	if err != nil {
		t.Fatalf("runtime ID: %v", err)
	}
	value, err := domain.NewRuntime(id, "fakeacp", nil, domain.RuntimeStatusReady, 0, now, now)
	if err != nil {
		t.Fatalf("runtime: %v", err)
	}
	return value
}

func newSessionValue(t *testing.T, rawID string, workspaceID domain.WorkspaceID, runtimeID domain.RuntimeID, now time.Time) domain.Session {
	t.Helper()
	id, err := domain.ParseSessionID(rawID)
	if err != nil {
		t.Fatalf("session ID: %v", err)
	}
	acpID, err := domain.ParseACPSessionID("acp_" + rawID)
	if err != nil {
		t.Fatalf("ACP ID: %v", err)
	}
	value, err := domain.NewSession(id, workspaceID, runtimeID, acpID, domain.SessionStatusCreating, 0, now, now)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	return value
}
