package bridge

import (
	"context"
	"encoding/json"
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

	lifecycleMu  sync.Mutex
	recoveryMu   sync.RWMutex
	recovering   map[domain.SessionID]struct{}
	pendingMu    sync.Mutex
	pending      map[domain.RuntimeID]map[domain.ACPSessionID][]json.RawMessage
	pendingBytes map[domain.RuntimeID]int
	pendingTotal int
	deliveryMu   sync.Mutex
	deliveryLocks map[domain.SessionID]*deliveryEntry
	receiptTTL   time.Duration
	vacuumHook   func() // test seam: called after successful vacuum
}

// deliveryEntry is a ref-counted per-session mutex that serializes durable
// event appends and their hub publication. The entry is removed from the map
// when the last holder releases it, preventing unbounded growth.
type deliveryEntry struct {
	mu   sync.Mutex
	refs int
}

type liveRuntime struct {
	value    domain.Runtime
	command  *exec.Cmd
	client   *acp.Client
	stopOnce sync.Once
}

func NewManager(database *store.Store, source Clock, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return &Manager{
		store:        database,
		clock:        source,
		logger:       logger,
		hub:          NewHub(),
		runtimes:     make(map[domain.RuntimeID]*liveRuntime),
		recovering:   make(map[domain.SessionID]struct{}),
		pending:      make(map[domain.RuntimeID]map[domain.ACPSessionID][]json.RawMessage),
		pendingBytes: make(map[domain.RuntimeID]int),
		deliveryLocks: make(map[domain.SessionID]*deliveryEntry),
		receiptTTL:   24 * time.Hour,
	}
}

func (m *Manager) Hub() *Hub {
	return m.hub
}

func (m *Manager) CreateRuntime(ctx context.Context, input CreateRuntime) (domain.Runtime, error) {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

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

func (m *Manager) startRuntime(ctx context.Context, value domain.Runtime) (*liveRuntime, error) {
	command := exec.Command(value.Command(), value.Args()...)
	configureProcessGroup(command)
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
	runtime := &liveRuntime{value: value, command: command, client: client}
	started := false
	defer func() {
		if !started {
			m.stopRuntime(runtime)
		}
	}()
	initializing, cancel := context.WithTimeout(ctx, initializeTimeout)
	defer cancel()
	var initialized acp.InitializeResult
	err = client.Request(initializing, "initialize", acp.InitializeParams{
		ProtocolVersion: 1,
		ClientInfo:      acp.ClientInfo{Name: "acp2api", Version: "v1"},
	}, &initialized)
	if err != nil {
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
	runtime.value = ready
	client.SetNotificationHandler(func(notification acp.Notification) {
		m.recordACPUpdate(runtime, notification)
	})
	m.replaceRuntime(ready.ID(), runtime)
	go m.watchRuntime(runtime)
	started = true
	return runtime, nil
}

func (m *Manager) stopRuntime(runtime *liveRuntime) {
	runtime.stopOnce.Do(func() {
		m.clearPendingUpdates(runtime.value.ID())
		if runtime.client != nil {
			_ = runtime.client.Close()
		}
		if runtime.command != nil && runtime.command.Process != nil {
			terminateProcessGroup(runtime.command)
			_ = runtime.command.Wait()
		}
	})
}

func (m *Manager) watchRuntime(runtime *liveRuntime) {
	<-runtime.client.Done()
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()

	m.mu.RLock()
	current := m.runtimes[runtime.value.ID()]
	m.mu.RUnlock()
	if current != runtime {
		return
	}
	m.stopRuntime(runtime)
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
	if runtime == nil {
		return nil, fmt.Errorf("%w: runtime %s", domain.ErrNotFound, id)
	}
	if runtime.value.Status() != domain.RuntimeStatusReady {
		return nil, fmt.Errorf("%w: runtime %s is %s", domain.ErrConflict, id, runtime.value.Status())
	}
	if runtime.client == nil {
		return nil, fmt.Errorf("%w: runtime %s", domain.ErrNotFound, id)
	}
	return runtime, nil
}
