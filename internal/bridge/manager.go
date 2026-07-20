package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"

	"acp2api/internal/acp"
	"acp2api/internal/domain"
	"acp2api/internal/store"
)

const initializeTimeout = 10 * time.Second

type Manager struct {
	store  *store.Store
	clock  Clock
	logger *slog.Logger
	hub    *Hub

	mu       sync.RWMutex
	runtimes map[domain.RuntimeID]*liveRuntime

	recoveryMu sync.RWMutex
	recovering map[domain.SessionID]struct{}
}

type liveRuntime struct {
	value   domain.Runtime
	command *exec.Cmd
	client  *acp.Client
}

func NewManager(database *store.Store, source Clock, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return &Manager{
		store:      database,
		clock:      source,
		logger:     logger,
		hub:        NewHub(),
		runtimes:   make(map[domain.RuntimeID]*liveRuntime),
		recovering: make(map[domain.SessionID]struct{}),
	}
}

func (m *Manager) Hub() *Hub {
	return m.hub
}

func (m *Manager) CreateRuntime(ctx context.Context, input CreateRuntime) (domain.Runtime, error) {
	id, err := domain.NewRuntimeID()
	if err != nil {
		return domain.Runtime{}, fmt.Errorf("create runtime ID: %w", err)
	}
	now := m.clock.Now()
	value, err := domain.NewRuntime(id, input.Command, input.Args, domain.RuntimeStatusStarting, 0, now, now)
	if err != nil {
		return domain.Runtime{}, err
	}
	if err := m.store.CreateRuntime(ctx, value); err != nil {
		return domain.Runtime{}, err
	}
	started, err := m.startRuntime(ctx, value)
	if err != nil {
		failed, updateErr := value.WithStatus(domain.RuntimeStatusFailed, m.clock.Now())
		if updateErr == nil {
			_ = m.store.UpdateRuntime(ctx, failed)
		}
		return domain.Runtime{}, err
	}
	return started.value, nil
}

func (m *Manager) RestartRuntime(ctx context.Context, id domain.RuntimeID) (domain.Runtime, error) {
	m.mu.RLock()
	current := m.runtimes[id]
	m.mu.RUnlock()
	if current == nil {
		return domain.Runtime{}, fmt.Errorf("%w: runtime %s is not live", domain.ErrNotFound, id)
	}

	restarting, err := current.value.WithStatus(domain.RuntimeStatusRestarting, m.clock.Now())
	if err != nil {
		return domain.Runtime{}, err
	}
	if err := m.store.UpdateRuntime(ctx, restarting); err != nil {
		return domain.Runtime{}, err
	}
	m.replaceRuntime(id, &liveRuntime{value: restarting})
	m.stopRuntime(current)

	next, err := restarting.WithGeneration(restarting.Generation()+1, m.clock.Now())
	if err != nil {
		return domain.Runtime{}, err
	}
	started, err := m.startRuntime(ctx, next)
	if err != nil {
		failed, updateErr := next.WithStatus(domain.RuntimeStatusFailed, m.clock.Now())
		if updateErr == nil {
			_ = m.store.UpdateRuntime(ctx, failed)
		}
		return domain.Runtime{}, err
	}
	m.recoverRuntimeSessions(ctx, started)
	return started.value, nil
}

func (m *Manager) DeleteRuntime(ctx context.Context, id domain.RuntimeID) error {
	sessions, err := m.store.ListSessions(ctx, store.SessionFilter{RuntimeID: &id})
	if err != nil {
		return err
	}
	if len(sessions) > 0 {
		return fmt.Errorf("%w: runtime has active sessions", domain.ErrConflict)
	}
	m.mu.RLock()
	current := m.runtimes[id]
	m.mu.RUnlock()
	if current != nil {
		m.stopRuntime(current)
		m.removeRuntime(id, current)
	}
	return m.store.DeleteRuntime(ctx, id)
}

func (m *Manager) startRuntime(ctx context.Context, value domain.Runtime) (*liveRuntime, error) {
	command := exec.Command(value.Command(), value.Args()...)
	input, err := command.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("runtime stdin: %w", err)
	}
	output, err := command.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("runtime stdout: %w", err)
	}
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("start runtime command: %w", err)
	}

	client := acp.NewClient(output, input)
	initializing, cancel := context.WithTimeout(ctx, initializeTimeout)
	defer cancel()
	var initialized acp.InitializeResult
	err = client.Request(initializing, "initialize", acp.InitializeParams{
		ProtocolVersion: 1,
		ClientInfo:      acp.ClientInfo{Name: "acp2api", Version: "v1"},
	}, &initialized)
	if err != nil {
		_ = client.Close()
		_ = command.Process.Kill()
		_ = command.Wait()
		return nil, fmt.Errorf("initialize runtime: %w", err)
	}

	capabilities := domain.Capabilities{
		LoadSession: initialized.AgentCapabilities.SupportsLoad(),
		List:        initialized.AgentCapabilities.SupportsList(),
		Resume:      initialized.AgentCapabilities.SessionCapabilities.Resume != nil,
		Close:       initialized.AgentCapabilities.SupportsClose(),
		Delete:      initialized.AgentCapabilities.SupportsDelete(),
	}
	ready, err := value.WithStatus(domain.RuntimeStatusReady, m.clock.Now())
	if err != nil {
		return nil, err
	}
	ready, err = ready.WithCapabilities(capabilities, m.clock.Now())
	if err != nil {
		return nil, err
	}
	if err := m.store.UpdateRuntime(ctx, ready); err != nil {
		return nil, err
	}
	runtime := &liveRuntime{value: ready, command: command, client: client}
	client.SetNotificationHandler(func(notification acp.Notification) {
		m.recordACPUpdate(runtime, notification)
	})
	m.replaceRuntime(ready.ID(), runtime)
	go m.watchRuntime(runtime)
	return runtime, nil
}

func (m *Manager) stopRuntime(runtime *liveRuntime) {
	if runtime.client != nil {
		_ = runtime.client.Close()
	}
	if runtime.command != nil && runtime.command.Process != nil {
		_ = runtime.command.Process.Kill()
		_ = runtime.command.Wait()
	}
}

func (m *Manager) watchRuntime(runtime *liveRuntime) {
	<-runtime.client.Done()
	m.mu.RLock()
	current := m.runtimes[runtime.value.ID()]
	m.mu.RUnlock()
	if current != runtime {
		return
	}
	stopped, err := runtime.value.WithStatus(domain.RuntimeStatusStopped, m.clock.Now())
	if err != nil {
		return
	}
	if err := m.store.UpdateRuntime(context.Background(), stopped); err != nil && !errors.Is(err, domain.ErrNotFound) {
		m.logger.Error("record stopped runtime", "runtime_id", runtime.value.ID(), "error", err)
	}
	m.replaceRuntime(runtime.value.ID(), &liveRuntime{value: stopped})
}

func (m *Manager) replaceRuntime(id domain.RuntimeID, replacement *liveRuntime) {
	m.mu.Lock()
	m.runtimes[id] = replacement
	m.mu.Unlock()
}

func (m *Manager) removeRuntime(id domain.RuntimeID, expected *liveRuntime) {
	m.mu.Lock()
	if m.runtimes[id] == expected {
		delete(m.runtimes, id)
	}
	m.mu.Unlock()
}

func (m *Manager) liveRuntime(id domain.RuntimeID) (*liveRuntime, error) {
	m.mu.RLock()
	runtime := m.runtimes[id]
	m.mu.RUnlock()
	if runtime == nil || runtime.client == nil {
		return nil, fmt.Errorf("%w: runtime %s", domain.ErrNotFound, id)
	}
	if runtime.value.Status() != domain.RuntimeStatusReady {
		return nil, fmt.Errorf("%w: runtime %s is %s", domain.ErrConflict, id, runtime.value.Status())
	}
	return runtime, nil
}
