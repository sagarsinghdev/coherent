package refserver_test

import (
	"context"
	"testing"
	"time"

	coherentv1 "github.com/sagarsinghdev/coherent/examples/grpc/gen/coherentv1"
	"github.com/sagarsinghdev/coherent/examples/grpc/refserver"
)

// A consumer that reconnects with the same subscriber ID before the server has
// noticed the old stream died must keep its new stream: the old handler exiting
// late must not tear it down.
func TestSameIDReconnectKeepsNewStream(t *testing.T) {
	owner := refserver.New(16, 128)
	client, cleanup := dialOwner(t, owner)
	defer cleanup()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if _, err := client.Subscribe(ctx, &coherentv1.SubscribeRequest{SubscriberId: "svc"}); err != nil {
		t.Fatal(err)
	}
	waitActive(t, owner, 1)
	newer, err := client.Subscribe(ctx, &coherentv1.SubscribeRequest{SubscriberId: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // old handler sees its channel closed and exits
	owner.Publish("k", "updated")

	if ev := recvWithin(t, newer, time.Second); ev.GetKey() != "k" {
		t.Fatalf("got %v; want key k", ev)
	}
	if owner.Active() != 1 {
		t.Fatalf("Active = %d; want 1", owner.Active())
	}
}

func waitActive(t *testing.T, s *refserver.Server, n int) {
	t.Helper()
	for i := 0; i < 200 && s.Active() != n; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if s.Active() != n {
		t.Fatalf("Active = %d; want %d", s.Active(), n)
	}
}
