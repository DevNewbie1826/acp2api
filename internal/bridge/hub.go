package bridge

import (
	"fmt"
	"sync"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

const (
	maxSubscribersPerSession = 16
	maxSubscribersTotal      = 128
)

type Hub struct {
	mu              sync.Mutex
	subscribers     map[domain.SessionID]map[chan session.Event]struct{}
	subscriberCount int
}

func NewHub() *Hub {
	return &Hub{subscribers: make(map[domain.SessionID]map[chan session.Event]struct{})}
}

func (h *Hub) Subscribe(id domain.SessionID) (<-chan session.Event, func(), error) {
	channel := make(chan session.Event, 64)
	h.mu.Lock()
	if len(h.subscribers[id]) >= maxSubscribersPerSession {
		h.mu.Unlock()
		return nil, nil, fmt.Errorf("%w: session subscriber limit reached", domain.ErrBusy)
	}
	if h.subscriberCount >= maxSubscribersTotal {
		h.mu.Unlock()
		return nil, nil, fmt.Errorf("%w: Bridge subscriber limit reached", domain.ErrBusy)
	}
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[chan session.Event]struct{})
	}
	h.subscribers[id][channel] = struct{}{}
	h.subscriberCount++
	h.mu.Unlock()

	var once sync.Once
	return channel, func() {
		once.Do(func() { h.unsubscribe(id, channel) })
	}, nil
}

func (h *Hub) Publish(id domain.SessionID, event session.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for channel := range h.subscribers[id] {
		select {
		case channel <- event:
		default:
			close(channel)
			delete(h.subscribers[id], channel)
			h.subscriberCount--
		}
	}
	if len(h.subscribers[id]) == 0 {
		delete(h.subscribers, id)
	}
}

// PublishTerminal delivers a terminal event and atomically closes every
// subscriber channel for the session, releasing their capacity. Used for
// session deletion so connected SSE streams receive EOF instead of holding
// a dead subscription indefinitely.
func (h *Hub) PublishTerminal(id domain.SessionID, event session.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for channel := range h.subscribers[id] {
		select {
		case channel <- event:
		default:
		}
		close(channel)
		delete(h.subscribers[id], channel)
		h.subscriberCount--
	}
	delete(h.subscribers, id)
}

func (h *Hub) unsubscribe(id domain.SessionID, channel chan session.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	subscribers := h.subscribers[id]
	if subscribers == nil {
		return
	}
	if _, ok := subscribers[channel]; !ok {
		return
	}
	delete(subscribers, channel)
	h.subscriberCount--
	close(channel)
	if len(subscribers) == 0 {
		delete(h.subscribers, id)
	}
}
