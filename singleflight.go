package coherent

import (
	"context"
	"fmt"
	"sync"
)

// flightGroup deduplicates concurrent loads by key: if a load for a key is
// already in flight, later callers wait for and share its result.
//
// Unlike a plain singleflight, each caller waits only as long as its own context
// allows, and the shared load is cancelled only once every caller has given up.
// A panic in the load is returned to every waiter as an error, so a misbehaving
// Loader can never wedge a key.
type flightGroup[K comparable, V any] struct {
	mu    sync.Mutex
	calls map[K]*flightCall[V]
}

type flightCall[V any] struct {
	done    chan struct{}
	val     V
	err     error
	waiters int
	cancel  context.CancelFunc
}

func newFlightGroup[K comparable, V any]() *flightGroup[K, V] {
	return &flightGroup[K, V]{calls: make(map[K]*flightCall[V])}
}

// Do runs fn for key at most once at a time. fn receives a context that keeps
// the first caller's values but is cancelled only when every waiting caller has
// returned. Each caller returns early with its own ctx.Err() if its ctx ends
// first.
func (g *flightGroup[K, V]) Do(ctx context.Context, key K, fn func(context.Context) (V, error)) (V, error) {
	g.mu.Lock()
	c, ok := g.calls[key]
	if ok {
		c.waiters++
	} else {
		lctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		c = &flightCall[V]{done: make(chan struct{}), waiters: 1, cancel: cancel}
		g.calls[key] = c
		go g.run(lctx, key, c, fn)
	}
	g.mu.Unlock()

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		if c.waiters == 0 {
			// Nobody is waiting any more: cancel the load and let the next caller
			// start a fresh one rather than join a cancelled flight.
			c.cancel()
			if g.calls[key] == c {
				delete(g.calls, key)
			}
		}
		g.mu.Unlock()
		var zero V
		return zero, ctx.Err()
	}
}

func (g *flightGroup[K, V]) run(ctx context.Context, key K, c *flightCall[V], fn func(context.Context) (V, error)) {
	defer func() {
		if r := recover(); r != nil {
			var zero V
			c.val, c.err = zero, fmt.Errorf("coherent: loader panicked: %v", r)
		}
		g.mu.Lock()
		if g.calls[key] == c {
			delete(g.calls, key)
		}
		g.mu.Unlock()
		c.cancel()
		close(c.done)
	}()
	c.val, c.err = fn(ctx)
}
