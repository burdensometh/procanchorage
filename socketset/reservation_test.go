package socketset

import (
	"context"
	"net"
	"testing"
)

func TestReservationHoldsEndpointAndAdoptsIntoLease(t *testing.T) {
	registry := New()
	defer registry.Close()

	probe, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	_ = probe.Close()
	// Replace the ephemeral port with a fixed-looking endpoint derived from
	// the probe so the test exercises the fixed-port path.
	fixed := "127.0.0.1:" + address[len("127.0.0.1:"):]

	resvOwner := ReservationOwner{Service: "anchor", Reservation: 7}
	binding, err := registry.Reserve(context.Background(), fixed, resvOwner)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if binding.Address != fixed {
		t.Fatalf("reservation address = %q, want %q", binding.Address, fixed)
	}
	if !registry.ReservationRegistered(resvOwner) {
		t.Fatal("reservation should be registered")
	}

	// A second reservation or a child lease cannot take the same endpoint.
	if _, err := registry.Reserve(context.Background(), fixed, ReservationOwner{Service: "taker", Reservation: 8}); err == nil {
		t.Fatal("second reservation on same endpoint succeeded")
	}
	leaseOwner := Owner{Service: "anchor", Generation: 3, Lease: 11}
	if _, err := registry.Acquire(context.Background(), fixed, leaseOwner); err == nil {
		t.Fatal("lease acquire on reserved endpoint succeeded")
	}

	// The held socket really occupies the port.
	conn, err := net.Dial("tcp", fixed)
	if err != nil {
		t.Fatalf("reserved endpoint not connectable: %v", err)
	}
	_ = conn.Close()

	// Resume adoption moves the socket to the new lease owner.
	leaseBinding, err := registry.AdoptReservation(resvOwner, leaseOwner)
	if err != nil {
		t.Fatalf("adopt reservation: %v", err)
	}
	if leaseBinding.Address != fixed || leaseBinding.Owner != leaseOwner {
		t.Fatalf("adopted binding = %+v", leaseBinding)
	}
	if registry.ReservationRegistered(resvOwner) {
		t.Fatal("reservation entry must be removed after adoption")
	}
	descriptor, err := registry.Duplicate(leaseOwner)
	if err != nil {
		t.Fatalf("duplicate adopted listener: %v", err)
	}
	inherited, err := net.FileListener(descriptor)
	_ = descriptor.Close()
	if err != nil {
		t.Fatalf("file listener from adopted socket: %v", err)
	}
	defer inherited.Close()
	if err := registry.HandOff(leaseOwner); err != nil {
		t.Fatalf("hand off adopted lease: %v", err)
	}
	if err := registry.Release(leaseOwner); err != nil {
		t.Fatalf("release adopted lease: %v", err)
	}
	// The inherited descriptor keeps the socket alive until closed, matching
	// a child process holding FD 3.
	if err := inherited.Close(); err != nil {
		t.Fatalf("close inherited adopted listener: %v", err)
	}

	// The endpoint is free again for a fresh owner.
	if _, err := registry.Acquire(context.Background(), fixed, Owner{Service: "taker", Generation: 1, Lease: 12}); err != nil {
		t.Fatalf("endpoint not reusable after lease release: %v", err)
	}
}

func TestReleaseReservationIsIdempotentAndConflictBindFails(t *testing.T) {
	registry := New()
	defer registry.Close()

	occupier, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupier.Close()
	address := occupier.Addr().String()

	owner := ReservationOwner{Service: "anchor", Reservation: 1}
	if _, err := registry.Reserve(context.Background(), address, owner); err == nil {
		t.Fatal("reservation must fail when the endpoint is externally occupied")
	}
	if err := registry.ReleaseReservation(owner); err != nil {
		t.Fatalf("release of unbound reservation must be idempotent: %v", err)
	}

	// A reservation on a free fixed port can be released, then re-reserved.
	freeProbe, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	freeAddress := freeProbe.Addr().String()
	_ = freeProbe.Close()
	if _, err := registry.Reserve(context.Background(), freeAddress, owner); err != nil {
		t.Fatalf("reserve free endpoint: %v", err)
	}
	if err := registry.ReleaseReservation(owner); err != nil {
		t.Fatalf("release held reservation: %v", err)
	}
	if err := registry.ReleaseReservation(owner); err != nil {
		t.Fatalf("second release must be idempotent: %v", err)
	}
	if bindings := registry.ReservationBindings(); len(bindings) != 0 {
		t.Fatalf("reservation bindings after release: %+v", bindings)
	}
}

func TestReserveRejectsEphemeralPortAndIncompleteOwner(t *testing.T) {
	registry := New()
	defer registry.Close()
	if _, err := registry.Reserve(context.Background(), "127.0.0.1:0", ReservationOwner{Service: "a", Reservation: 1}); err == nil {
		t.Fatal("ephemeral port reservation must be rejected")
	}
	if _, err := registry.Reserve(context.Background(), "127.0.0.1:8080", ReservationOwner{Service: "", Reservation: 1}); err == nil {
		t.Fatal("empty service owner must be rejected")
	}
	if _, err := registry.Reserve(context.Background(), "not-an-endpoint", ReservationOwner{Service: "a", Reservation: 1}); err == nil {
		t.Fatal("invalid endpoint must be rejected")
	}
}
