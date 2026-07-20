package bridge

import (
	"sync"

	"acp2api/internal/domain"
	"acp2api/internal/session"
)

type Hub struct {
	mu          sync.Mutex
	subscribers map[domain.SessionID]map[chan session.Event]struct{}
}

func NewHub() *Hub {
	return &Hub{subscribers: make(map[domain.SessionID]map[chan session.Event]struct{})}
}

func (h *Hub) Subscribe(id domain.SessionID) (<-chan session.Event, func()) {
	channel := make(chan session.Event, 64)
	h.mu.Lock()
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[chan session.Event]struct{})
	}
	h.subscribers[id][channel] = struct{}{}
	h.mu.Unlock()

	var once sync.Once
	return channel, func() {
		once.Do(func() { h.unsubscribe(id, channel) })
	}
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
		}
	}
	if len(h.subscribers[id]) == 0 {
		delete(h.subscribers, id)
	}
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
	close(channel)
	if len(subscribers) == 0 {
		delete(h.subscribers, id)
	}
}
