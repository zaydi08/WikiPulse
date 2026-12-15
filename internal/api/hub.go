package api

import (
	"sync"
	"sync/atomic"
)

// Message is one server-sent event: a type ("edit", "trending", "detection") and JSON data.
type Message struct {
	Event string
	Data  []byte
}

// Hub fans messages out to every connected browser.
//
// Each subscriber gets its own buffered channel. Broadcast never blocks: if a
// browser is too slow to keep up (bad Wi-Fi, background tab), its buffer fills
// and further messages for *that* client are dropped and counted. One slow
// client must never stall the stream for everyone else.
type Hub struct {
	mu      sync.RWMutex
	subs    map[chan Message]struct{}
	buf     int
	dropped atomic.Int64
	sent    atomic.Int64
}

func NewHub(buffer int) *Hub {
	return &Hub{subs: map[chan Message]struct{}{}, buf: buffer}
}

// Subscribe registers a client. Call the returned func to leave.
func (h *Hub) Subscribe() (<-chan Message, func()) {
	ch := make(chan Message, h.buf)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.subs, ch)
		h.mu.Unlock()
	}
}

// Broadcast delivers m to every subscriber that has room.
func (h *Hub) Broadcast(m Message) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.subs {
		select {
		case ch <- m:
			h.sent.Add(1)
		default:
			h.dropped.Add(1)
		}
	}
}

// Clients is the number of connected subscribers.
func (h *Hub) Clients() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs)
}

// Sent is how many messages were queued to clients.
func (h *Hub) Sent() int64 { return h.sent.Load() }

// Dropped is how many messages were skipped for slow clients.
func (h *Hub) Dropped() int64 { return h.dropped.Load() }
