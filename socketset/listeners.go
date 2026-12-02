package socketset

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
)

var ErrStaleOwner = errors.New("listener ownership no longer matches")
var ErrClosed = errors.New("listener registry is closed")

type Owner struct {
	Service    string `json:"service"`
	Generation uint64 `json:"generation"`
	Lease      uint64 `json:"lease"`
}

type Binding struct {
	Owner   Owner  `json:"owner"`
	Address string `json:"address"`
	// Endpoint names the member of the service's listener group this binding
	// satisfies. The legacy single-port contract uses "primary".
	Endpoint string `json:"endpoint,omitempty"`
	// Primary marks the endpoint delivered on the original first descriptor
	// (FD 3). Exactly one binding per acquisition is primary.
	Primary bool `json:"primary,omitempty"`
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
	bindings, err := registry.AcquireGroup(ctx, owner, []Requested{{Name: "primary", Listen: requested}})
	if err != nil {
		return Binding{}, err
	}
	return bindings[0], nil
}

// Requested is one endpoint a caller wants bound. It pairs the manifest-side
// endpoint name with the loopback address to reserve.
type Requested struct {
	Name   string
	Listen string
}

// AcquireGroup binds every requested endpoint or none of them. Leases are
// assigned consecutively from owner.Lease. If any bind fails, every socket
// already acquired for this group is closed and the registry is left exactly
// as it was, so a partially bound group never appears active. The returned
// bindings are in request order; the first is marked Primary.
func (registry *Registry) AcquireGroup(ctx context.Context, owner Owner, requested []Requested) ([]Binding, error) {
	if len(requested) == 0 {
		return nil, errors.New("listener allocation requires at least one endpoint")
	}
	if owner.Service == "" || owner.Generation == 0 || owner.Lease == 0 {
		return nil, errors.New("listener allocation requires a service, generation and lease")
	}
	addresses := make([]netip.AddrPort, len(requested))
	seenNames := make(map[string]bool, len(requested))
	for i, want := range requested {
		if want.Name == "" || seenNames[want.Name] {
			return nil, fmt.Errorf("endpoint %q is unnamed or repeated", want.Name)
		}
		seenNames[want.Name] = true
		address, err := loopback(want.Listen)
		if err != nil {
			return nil, err
		}
		addresses[i] = address
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return nil, ErrClosed
	}
	for i := range requested {
		lease := owner.Lease + uint64(i)
		if lease < owner.Lease {
			return nil, errors.New("listener lease counter overflowed")
		}
		if _, exists := registry.byLease[lease]; exists {
			return nil, fmt.Errorf("lease %d is already registered", lease)
		}
		if addresses[i].Port() != 0 && registry.byAddr[addresses[i].String()] != 0 {
			return nil, fmt.Errorf("listener %s is already owned", addresses[i])
		}
	}
	var acquired []*entry
	rollback := func() {
		for _, entry := range acquired {
			_ = entry.socket.Close()
		}
	}
	for i, want := range requested {
		address := addresses[i]
		network := "tcp4"
		if address.Addr().Is6() {
			network = "tcp6"
		}
		var config net.ListenConfig
		listener, err := config.Listen(ctx, network, address.String())
		if err != nil {
			rollback()
			return nil, fmt.Errorf("bind endpoint %s at %s: %w", want.Name, address, err)
		}
		socket := listener.(*net.TCPListener)
		actual := socket.Addr().String()
		if registry.byAddr[actual] != 0 {
			socket.Close()
			rollback()
			return nil, fmt.Errorf("allocated endpoint %s still has a recorded owner", actual)
		}
		binding := Binding{
			Owner:   Owner{Service: owner.Service, Generation: owner.Generation, Lease: owner.Lease + uint64(i)},
			Address: actual, Endpoint: want.Name, Primary: i == 0,
		}
		entry := &entry{binding: binding, socket: socket}
		acquired = append(acquired, entry)
	}
	bindings := make([]Binding, len(acquired))
	for i, entry := range acquired {
		bindings[i] = entry.binding
		registry.byLease[entry.binding.Owner.Lease] = entry
		registry.byAddr[entry.binding.Address] = entry.binding.Owner.Lease
	}
	return bindings, nil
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
