package socketset

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestListenerRemainsExclusiveAndStaleReleaseIsRejected(t *testing.T) {
	r := New()
	defer r.Close()
	a := Owner{Service: "a", Generation: 1, Lease: 1}
	b := Owner{Service: "b", Generation: 2, Lease: 2}
	binding, err := r.Acquire(context.Background(), "127.0.0.1:0", a)
	if err != nil {
		t.Fatal(err)
	}
	descriptor, err := r.Duplicate(a)
	if err != nil {
		t.Fatal(err)
	}
	inherited, err := net.FileListener(descriptor)
	descriptor.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer inherited.Close()
	if err := r.HandOff(a); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Acquire(context.Background(), binding.Address, b); err == nil {
		t.Fatal("bound an address with a live owner")
	}
	if err := r.Release(Owner{Service: "a", Generation: 2, Lease: 1}); !errors.Is(err, ErrStaleOwner) {
		t.Fatalf("release stale generation: %v", err)
	}
	inherited.Close()
	if err := r.Release(a); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Acquire(context.Background(), binding.Address, b); err != nil {
		t.Fatalf("address was not reusable after exit: %v", err)
	}
}

func BenchmarkEphemeralListenerLifecycle(b *testing.B) {
	r := New()
	defer r.Close()
	id := uint64(0)
	for b.Loop() {
		id++
		owner := Owner{Service: "fixture", Generation: id, Lease: id}
		if _, err := r.Acquire(context.Background(), "127.0.0.1:0", owner); err != nil {
			b.Fatal(err)
		}
		if err := r.Release(owner); err != nil {
			b.Fatal(err)
		}
	}
}
