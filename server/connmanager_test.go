package server

import "testing"

func TestRegisterBroadcastUnregister(t *testing.T) {
	m := NewConnectionManager[int](4)
	ch, unregister := m.Register("c1")
	if m.Active() != 1 {
		t.Fatalf("Active = %d; want 1", m.Active())
	}

	m.Broadcast(7)
	select {
	case v := <-ch:
		if v != 7 {
			t.Fatalf("received %d; want 7", v)
		}
	default:
		t.Fatal("expected broadcast to deliver")
	}
	if m.Sent() != 1 {
		t.Fatalf("Sent = %d; want 1", m.Sent())
	}

	unregister()
	if m.Active() != 0 {
		t.Fatalf("Active = %d; want 0", m.Active())
	}
	if _, open := <-ch; open {
		t.Fatal("channel should be closed after unregister")
	}
	unregister() // idempotent: must not panic
}

// A full buffer must disconnect the consumer, never drop silently: the closed
// channel ends its stream, and it clears its cache when it reconnects.
func TestBroadcastDisconnectsLaggingConsumer(t *testing.T) {
	m := NewConnectionManager[int](1)
	slow, _ := m.Register("slow")
	fast, _ := m.Register("fast")

	m.Broadcast(1)
	<-fast
	m.Broadcast(2) // slow's buffer is still full

	if m.Disconnected() != 1 {
		t.Fatalf("Disconnected = %d; want 1", m.Disconnected())
	}
	if m.Active() != 1 {
		t.Fatalf("Active = %d; want 1 (only fast)", m.Active())
	}
	if v := <-slow; v != 1 {
		t.Fatalf("slow got %d; want buffered 1", v)
	}
	if _, open := <-slow; open {
		t.Fatal("slow consumer's channel should be closed after it fell behind")
	}
	if v := <-fast; v != 2 {
		t.Fatalf("fast got %d; want 2", v)
	}
}

func TestRegisterReplaceClosesOld(t *testing.T) {
	m := NewConnectionManager[int](1)
	old, _ := m.Register("c1")
	_, _ = m.Register("c1") // replaces
	if _, open := <-old; open {
		t.Fatal("old channel should be closed when id re-registers")
	}
	if m.Active() != 1 {
		t.Fatalf("Active = %d; want 1", m.Active())
	}
}

// A replaced stream that exits late must not remove its replacement.
func TestStaleUnregisterKeepsReplacement(t *testing.T) {
	m := NewConnectionManager[int](4)
	_, oldUnregister := m.Register("svc")
	cur, _ := m.Register("svc")
	oldUnregister()
	if m.Active() != 1 {
		t.Fatalf("Active = %d; want 1: the stale unregister removed the new stream", m.Active())
	}
	m.Broadcast(9)
	if v := <-cur; v != 9 {
		t.Fatalf("got %d; want 9", v)
	}
}
