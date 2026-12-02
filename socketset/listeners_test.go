package socketset

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestGroupAcquisitionIsAllOrNothing(t *testing.T) {
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	taken := occupied.Addr().String()

	r := New()
	defer r.Close()
	owner := Owner{Service: "grouped", Generation: 1, Lease: 10}
	requested := []Requested{
		{Name: "primary", Listen: "127.0.0.1:0"},
		{Name: "metrics", Listen: taken},
	}
	if _, err := r.AcquireGroup(context.Background(), owner, requested); err == nil {
		t.Fatal("bound a group whose second endpoint is already owned")
	}
	if bindings := r.Bindings(); len(bindings) != 0 {
		t.Fatalf("failed group left bindings behind: %+v", bindings)
	}
	// The ephemeral member acquired before the failure must have been returned;
	// a fresh group can bind one again and the taken endpoint stays occupied.
	next := Owner{Service: "grouped", Generation: 2, Lease: 20}
	bindings, err := r.AcquireGroup(context.Background(), next, []Requested{{Name: "primary", Listen: "127.0.0.1:0"}})
	if err != nil {
		t.Fatalf("re-acquire after rollback: %v", err)
	}
	if bindings[0].Owner.Lease != 20 || !bindings[0].Primary || bindings[0].Endpoint != "primary" {
		t.Fatalf("unexpected binding: %+v", bindings[0])
	}
}

func TestGroupAcquisitionAssignsOrderedLeasesAndRoles(t *testing.T) {
	r := New()
	defer r.Close()
	owner := Owner{Service: "grouped", Generation: 3, Lease: 40}
	bindings, err := r.AcquireGroup(context.Background(), owner, []Requested{
		{Name: "primary", Listen: "127.0.0.1:0"},
		{Name: "admin", Listen: "127.0.0.1:0"},
		{Name: "metrics", Listen: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 3 {
		t.Fatalf("bindings = %d", len(bindings))
	}
	addresses := make(map[string]bool)
	for i, binding := range bindings {
		if binding.Owner.Lease != 40+uint64(i) {
			t.Errorf("binding %d lease = %d", i, binding.Owner.Lease)
		}
		if binding.Primary != (i == 0) {
			t.Errorf("binding %d primary = %t", i, binding.Primary)
		}
		if addresses[binding.Address] {
			t.Errorf("duplicate address %s", binding.Address)
		}
		addresses[binding.Address] = true
	}
	if bindings[0].Endpoint != "primary" || bindings[2].Endpoint != "metrics" {
		t.Fatalf("endpoint order lost: %+v", bindings)
	}
	for _, binding := range bindings {
		if err := r.Release(binding.Owner); err != nil {
			t.Fatal(err)
		}
	}
}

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
