package coherent

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// An invalidation that lands while a load is in flight must not let the value
// read before the change be cached after it.
func TestGetOrLoadInvalidatedMidLoadIsNotCached(t *testing.T) {
	cache := NewMemCache[string, string](Options[string, string]{})
	src := NewMemorySource[string](8)

	var owner atomic.Value
	owner.Store("v1")
	fetched := make(chan struct{})
	release := make(chan struct{})
	lc := NewLoadingCache[string, string](cache, func(context.Context, string) (string, error) {
		v := owner.Load().(string)
		close(fetched)
		<-release
		return v, nil
	})
	h := NewHandler[string, string](lc, src, nil) // the LoadingCache, not the raw cache

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = h.Run(ctx) }()

	done := make(chan string)
	go func() { v, _ := lc.GetOrLoad(ctx, "k"); done <- v }()
	<-fetched
	owner.Store("v2")
	src.Publish(Event[string]{Key: "k", TimestampMs: 1})
	eventually(t, func() bool { return lc.gen("k").Load() == 1 })
	close(release)
	if v := <-done; v != "v1" {
		t.Fatalf("caller got %q; want the value it loaded, v1", v)
	}
	if v, ok := cache.Get("k"); ok {
		t.Fatalf("stale %q cached after invalidation", v)
	}
}

func TestGetOrLoadClearMidLoadIsNotCached(t *testing.T) {
	cache := NewMemCache[string, int](Options[string, int]{})
	release := make(chan struct{})
	started := make(chan struct{})
	lc := NewLoadingCache[string, int](cache, func(context.Context, string) (int, error) {
		close(started)
		<-release
		return 1, nil
	})
	done := make(chan struct{})
	go func() { _, _ = lc.GetOrLoad(context.Background(), "k"); close(done) }()
	<-started
	lc.Clear()
	close(release)
	<-done
	if _, ok := cache.Get("k"); ok {
		t.Fatal("value loaded before Clear was cached after it")
	}
}

func TestGetOrLoadPanicDoesNotWedgeKey(t *testing.T) {
	var panicNow atomic.Bool
	panicNow.Store(true)
	started := make(chan struct{}, 1)
	lc := NewLoadingCache[string, int](NewMemCache[string, int](Options[string, int]{}),
		func(context.Context, string) (int, error) {
			if panicNow.Load() {
				started <- struct{}{}
				time.Sleep(20 * time.Millisecond)
				panic("boom")
			}
			return 7, nil
		})
	errc := make(chan error, 2)
	go func() { _, err := lc.GetOrLoad(context.Background(), "k"); errc <- err }()
	<-started
	go func() { _, err := lc.GetOrLoad(context.Background(), "k"); errc <- err }()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errc:
			if err == nil {
				t.Fatal("want an error from the panicking load")
			}
		case <-time.After(time.Second):
			t.Fatal("caller still blocked after loader panic")
		}
	}
	panicNow.Store(false)
	if v, err := lc.GetOrLoad(context.Background(), "k"); err != nil || v != 7 {
		t.Fatalf("after panic, GetOrLoad = %d,%v; want 7,nil", v, err)
	}
}

func TestGetOrLoadCallerCancelDoesNotFailOthers(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	lc := NewLoadingCache[string, int](NewMemCache[string, int](Options[string, int]{}),
		func(ctx context.Context, _ string) (int, error) {
			close(started)
			select {
			case <-release:
				return 5, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	ctx1, cancel1 := context.WithCancel(context.Background())
	err1 := make(chan error, 1)
	go func() { _, err := lc.GetOrLoad(ctx1, "k"); err1 <- err }()
	<-started
	res := make(chan int, 1)
	go func() { v, _ := lc.GetOrLoad(context.Background(), "k"); res <- v }()
	time.Sleep(20 * time.Millisecond)
	cancel1()
	if err := <-err1; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller: %v; want context.Canceled", err)
	}
	close(release)
	if v := <-res; v != 5 {
		t.Fatalf("second caller got %d; want 5", v)
	}
}

func TestGetOrLoadAllCallersGoneCancelsLoad(t *testing.T) {
	cancelled := make(chan struct{})
	lc := NewLoadingCache[string, int](NewMemCache[string, int](Options[string, int]{}),
		func(ctx context.Context, _ string) (int, error) {
			<-ctx.Done()
			close(cancelled)
			return 0, ctx.Err()
		})
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, _ = lc.GetOrLoad(ctx, "k") }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("load not cancelled after its only caller left")
	}
}
