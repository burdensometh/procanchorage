// Package socketset2 is the version 2 listener registry. Ownership is keyed
// by a domain-qualified service ref instead of a bare service name.
package socketset2

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"

	"procanchorage/graph2"
)

var ErrStaleOwner = errors.New("listener ownership no longer matches")
var ErrClosed = errors.New("listener registry is closed")

type Owner struct {
	Service    graph2.Ref `json:"service"`
	Generation uint64     `json:"generation"`
	Lease      uint64     `json:"lease"`
}

type Binding struct {
	Owner   Owner  `json:"owner"`
	Address string `json:"address"`
}

type entry struct {
	binding Binding
	socket  *net.TCPListener
}

type Registry struct {
	mu      sync.Mutex
	byLease map[uint64]*entry
	byAddr  map[string]uint64
	closed  bool
}

func New() *Registry {
	return &Registry{byLease: make(map[uint64]*entry), byAddr: make(map[string]uint64)}
}

func (registry *Registry) Acquire(ctx context.Context, requested string, owner Owner) (Binding, error) {
	address, err := loopback(requested)
	if err != nil {
		return Binding{}, err
	}
	if !owner.Service.Valid() || owner.Generation == 0 || owner.Lease == 0 {
		return Binding{}, errors.New("listener allocation requires a service, generation and lease")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return Binding{}, ErrClosed
	}
	if _, exists := registry.byLease[owner.Lease]; exists {
		return Binding{}, fmt.Errorf("lease %d is already registered", owner.Lease)
	}
	if address.Port() != 0 && registry.byAddr[address.String()] != 0 {
		return Binding{}, fmt.Errorf("listener %s is already owned", address)
	}
	network := "tcp4"
	if address.Addr().Is6() {
		network = "tcp6"
	}
	var config net.ListenConfig
	listener, err := config.Listen(ctx, network, address.String())
	if err != nil {
		return Binding{}, fmt.Errorf("bind listener %s: %w", address, err)
	}
	socket := listener.(*net.TCPListener)
	actual := socket.Addr().String()
	if registry.byAddr[actual] != 0 {
		socket.Close()
		return Binding{}, fmt.Errorf("allocated endpoint %s still has a recorded owner", actual)
	}
	binding := Binding{Owner: owner, Address: actual}
	registry.byLease[owner.Lease] = &entry{binding: binding, socket: socket}
	registry.byAddr[actual] = owner.Lease
	return binding, nil
}

func loopback(raw string) (netip.AddrPort, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
		return netip.AddrPort{}, errors.New("listener requires a numeric loopback endpoint")
	}
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port()), nil
}

func (registry *Registry) Duplicate(owner Owner) (*os.File, error) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, err := registry.LookupLocked(owner)
	if err != nil {
		return nil, err
	}
	if entry.socket == nil {
		return nil, errors.New("listen descriptor has already been handed to the process")
	}
	file, err := entry.socket.File()
	if err != nil {
		return nil, fmt.Errorf("duplicate listener %d: %w", owner.Lease, err)
	}
	return file, nil
}

func (registry *Registry) HandOff(owner Owner) error {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, err := registry.LookupLocked(owner)
	if err != nil {
		return err
	}
	if entry.socket == nil {
		return nil
	}
	socket := entry.socket
	entry.socket = nil
	return socket.Close()
}

func (registry *Registry) Release(owner Owner) error {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, err := registry.LookupLocked(owner)
	if err != nil {
		return err
	}
	delete(registry.byLease, owner.Lease)
	delete(registry.byAddr, entry.binding.Address)
	if entry.socket != nil {
		return entry.socket.Close()
	}
	return nil
}

func (registry *Registry) LookupLocked(owner Owner) (*entry, error) {
	if registry.closed {
		return nil, ErrClosed
	}
	entry, found := registry.byLease[owner.Lease]
	if !found || entry.binding.Owner != owner {
		return nil, ErrStaleOwner
	}
	return entry, nil
}

func (registry *Registry) Bindings() []Binding {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	out := make([]Binding, 0, len(registry.byLease))
	for _, entry := range registry.byLease {
		out = append(out, entry.binding)
	}
	slices.SortFunc(out, func(a, b Binding) int {
		switch {
		case a.Owner.Lease < b.Owner.Lease:
			return -1
		case a.Owner.Lease > b.Owner.Lease:
			return 1
		default:
			return 0
		}
	})
	return out
}

func (registry *Registry) Close() error {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	var joined error
	for _, entry := range registry.byLease {
		if entry.socket != nil {
			joined = errors.Join(joined, entry.socket.Close())
		}
	}
	clear(registry.byAddr)
	clear(registry.byLease)
	registry.closed = true
	return joined
}
