package server

import (
	"sync"
	"sync/atomic"
)

// ConnectionManager maintains a registry of connected consumers and broadcasts
// events to all of them without blocking.
//
// A consumer that cannot keep up is disconnected, not silently skipped: when an
// event does not fit in a consumer's buffer, its channel is closed and it is
// removed. The consumer's stream then ends, it reconnects, and the
// clear-on-reconnect rule flushes whatever it might have missed. Silently
// dropping the event instead would leave that consumer connected and serving the
// stale key until TTL, with nothing to tell it so.
//
// ConnectionManager is safe for concurrent use.
type ConnectionManager[E any] struct {
	mu      sync.RWMutex
	conns   map[string]chan E
	bufSize int

	sent         atomic.Int64
	disconnected atomic.Int64
}

// NewConnectionManager returns a manager whose per-consumer channels have the
// given buffer size. A bufSize below 1 is raised to 1.
func NewConnectionManager[E any](bufSize int) *ConnectionManager[E] {
	if bufSize < 1 {
		bufSize = 1
	}
	return &ConnectionManager[E]{
		conns:   make(map[string]chan E),
		bufSize: bufSize,
	}
}

// Register allocates a buffered channel for id and returns it for the caller to
// stream from, with an unregister func that removes this registration only. It
// MUST be called before starting replay for that consumer.
//
// If id is already registered, the previous channel is closed and replaced. The
// previous holder's unregister func then does nothing, so a stale stream that
// exits late can never tear down its replacement.
//
// The returned channel is closed on unregister, on replacement, and when the
// consumer falls behind (see ConnectionManager); treat a closed channel as "end
// the stream so the consumer reconnects".
func (m *ConnectionManager[E]) Register(id string) (events <-chan E, unregister func()) {
	ch := make(chan E, m.bufSize)
	m.mu.Lock()
	if old, ok := m.conns[id]; ok {
		close(old)
	}
	m.conns[id] = ch
	m.mu.Unlock()
	return ch, func() { m.remove(id, ch) }
}

// remove deletes id only if it is still registered to ch.
func (m *ConnectionManager[E]) remove(id string, ch chan E) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.conns[id]; ok && cur == ch {
		delete(m.conns, id)
		close(ch)
		return true
	}
	return false
}

// Broadcast sends ev to every connected consumer without blocking. A consumer
// whose buffer is full is disconnected (see Disconnected).
func (m *ConnectionManager[E]) Broadcast(ev E) {
	type lag struct {
		id string
		ch chan E
	}
	var lagging []lag

	m.mu.RLock()
	for id, ch := range m.conns {
		select {
		case ch <- ev:
			m.sent.Add(1)
		default:
			lagging = append(lagging, lag{id, ch})
		}
	}
	m.mu.RUnlock()

	for _, l := range lagging {
		if m.remove(l.id, l.ch) {
			m.disconnected.Add(1)
		}
	}
}

// Active returns the number of connected consumers.
func (m *ConnectionManager[E]) Active() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.conns)
}

// Sent returns the total number of successful broadcast sends.
func (m *ConnectionManager[E]) Sent() int64 { return m.sent.Load() }

// Disconnected returns how many consumers were disconnected for falling behind.
// A rising count means consumer buffers are too small or consumers too slow.
func (m *ConnectionManager[E]) Disconnected() int64 { return m.disconnected.Load() }
