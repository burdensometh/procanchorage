package socketset2

import (
	"context"
	"errors"
	"net"
	"testing"

	"procanchorage/graph2"
)

func TestListenerRemainsExclusiveAndStaleReleaseIsRejected(t *testing.T) {
	r := New()
	defer r.Close()
	a := Owner{Service: graph2.MustRef("billing", "a"), Generation: 1, Lease: 1}
	b := Owner{Service: graph2.MustRef("billing", "b"), Generation: 2, Lease: 2}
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
	stale := a
	stale.Generation = 2
	if err := r.Release(stale); !errors.Is(err, ErrStaleOwner) {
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

func TestSameNameInTwoDomainsHasIndependentOwners(t *testing.T) {
	r := New()
	defer r.Close()
	first := Owner{Service: graph2.MustRef(graph2.DefaultDomain, "api"), Generation: 1, Lease: 1}
	second := Owner{Service: graph2.MustRef("billing", "api"), Generation: 1, Lease: 2}
	if _, err := r.Acquire(context.Background(), "127.0.0.1:0", first); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Acquire(context.Background(), "127.0.0.1:0", second); err != nil {
		t.Fatalf("same-name cross-domain owner rejected: %v", err)
	}
	if err := r.Release(first); err != nil {
		t.Fatal(err)
	}
	if err := r.Release(second); err != nil {
		t.Fatal(err)
	}
}
