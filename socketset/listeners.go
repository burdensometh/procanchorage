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
}

// ReservationOwner identifies a durable port reservation held by the
// supervisor while a service is operator-paused. Its ID comes from the
// snapshot's reservation counter and lives in a map separate from child
// listener leases.
type ReservationOwner struct {
	Service     string `json:"service"`
	Reservation uint64 `json:"reservation"`
}

type ReservationBinding struct {
	Owner   ReservationOwner `json:"owner"`
	Address string           `json:"address"`
}

type entry struct {
	binding Binding
	socket  *net.TCPListener
}

type reservationEntry struct {
	binding ReservationBinding
	socket  *net.TCPListener
}

type Registry struct {
	mu         sync.Mutex
	byLease    map[uint64]*entry
	byAddr     map[string]uint64
	byResv     map[uint64]*reservationEntry
	byResvAddr map[string]uint64
	closed     bool
}

func New() *Registry {
	return &Registry{
		byLease: make(map[uint64]*entry), byAddr: make(map[string]uint64),
		byResv: make(map[uint64]*reservationEntry), byResvAddr: make(map[string]uint64),
	}
}

func (registry *Registry) Acquire(ctx context.Context, requested string, owner Owner) (Binding, error) {
	address, err := loopback(requested)
	if err != nil {
		return Binding{}, err
	}
	if owner.Service == "" || owner.Generation == 0 || owner.Lease == 0 {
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
	if address.Port() != 0 && (registry.byAddr[address.String()] != 0 || registry.byResvAddr[address.String()] != 0) {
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
	if registry.byAddr[actual] != 0 || registry.byResvAddr[actual] != 0 {
		socket.Close()
		return Binding{}, fmt.Errorf("allocated endpoint %s still has a recorded owner", actual)
	}
	binding := Binding{Owner: owner, Address: actual}
	registry.byLease[owner.Lease] = &entry{binding: binding, socket: socket}
	registry.byAddr[actual] = owner.Lease
	return binding, nil
}

// Reserve binds a fixed loopback endpoint and keeps the listening socket open
// inside the registry as a supervisor-held port reservation. The socket is
// never handed to a child: it is either released by ReleaseReservation or
// adopted into a child lease by AdoptReservation when the service resumes.
func (registry *Registry) Reserve(ctx context.Context, requested string, owner ReservationOwner) (ReservationBinding, error) {
	address, err := loopback(requested)
	if err != nil {
		return ReservationBinding{}, err
	}
	if address.Port() == 0 {
		return ReservationBinding{}, errors.New("port reservation requires a fixed loopback port")
	}
	if owner.Service == "" || owner.Reservation == 0 {
		return ReservationBinding{}, errors.New("reservation requires a service and id")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return ReservationBinding{}, ErrClosed
	}
	if _, exists := registry.byResv[owner.Reservation]; exists {
		return ReservationBinding{}, fmt.Errorf("reservation %d is already registered", owner.Reservation)
	}
	if registry.byAddr[address.String()] != 0 || registry.byResvAddr[address.String()] != 0 {
		return ReservationBinding{}, fmt.Errorf("reserved endpoint %s is already owned", address)
	}
	network := "tcp4"
	if address.Addr().Is6() {
		network = "tcp6"
	}
	var config net.ListenConfig
	listener, err := config.Listen(ctx, network, address.String())
	if err != nil {
		return ReservationBinding{}, fmt.Errorf("bind reservation %s: %w", address, err)
	}
	socket := listener.(*net.TCPListener)
	actual := socket.Addr().String()
	if registry.byAddr[actual] != 0 || registry.byResvAddr[actual] != 0 {
		_ = socket.Close()
		return ReservationBinding{}, fmt.Errorf("reserved endpoint %s still has a recorded owner", actual)
	}
	binding := ReservationBinding{Owner: owner, Address: actual}
	registry.byResv[owner.Reservation] = &reservationEntry{binding: binding, socket: socket}
	registry.byResvAddr[actual] = owner.Reservation
	return binding, nil
}

// ReservationRegistered reports whether the registry currently holds the
// reservation socket for owner.
func (registry *Registry) ReservationRegistered(owner ReservationOwner) bool {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, exists := registry.byResv[owner.Reservation]
	return exists && entry.binding.Owner == owner
}

// ReleaseReservation closes and forgets a held reservation. It is idempotent:
// a reservation whose rebuild failed (no socket was ever bound) is absent.
func (registry *Registry) ReleaseReservation(owner ReservationOwner) error {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, exists := registry.byResv[owner.Reservation]
	if !exists || entry.binding.Owner != owner {
		return nil
	}
	delete(registry.byResv, owner.Reservation)
	delete(registry.byResvAddr, entry.binding.Address)
	if entry.socket != nil {
		return entry.socket.Close()
	}
	return nil
}

// AdoptReservation moves a held reservation socket under a new child lease
// owner. The returned Binding and lease entry participate in the normal
// duplicate/hand-off/release lifecycle, so the resumed child inherits the same
// endpoint without a rebind race.
func (registry *Registry) AdoptReservation(reservation ReservationOwner, lease Owner) (Binding, error) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return Binding{}, ErrClosed
	}
	resv, exists := registry.byResv[reservation.Reservation]
	if !exists || resv.binding.Owner != reservation {
		return Binding{}, ErrStaleOwner
	}
	if lease.Service == "" || lease.Generation == 0 || lease.Lease == 0 {
		return Binding{}, errors.New("adoption requires a complete lease owner")
	}
	if _, exists := registry.byLease[lease.Lease]; exists {
		return Binding{}, fmt.Errorf("lease %d is already registered", lease.Lease)
	}
	address := resv.binding.Address
	if registry.byAddr[address] != 0 {
		return Binding{}, fmt.Errorf("address %s already has a lease owner", address)
	}
	delete(registry.byResv, reservation.Reservation)
	delete(registry.byResvAddr, address)
	binding := Binding{Owner: lease, Address: address}
	registry.byLease[lease.Lease] = &entry{binding: binding, socket: resv.socket}
	registry.byAddr[address] = lease.Lease
	return binding, nil
}

// ReservationBindings returns the currently held reservation bindings sorted
// by reservation ID.
func (registry *Registry) ReservationBindings() []ReservationBinding {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	out := make([]ReservationBinding, 0, len(registry.byResv))
	for _, entry := range registry.byResv {
		out = append(out, entry.binding)
	}
	slices.SortFunc(out, func(a, b ReservationBinding) int {
		switch {
		case a.Owner.Reservation < b.Owner.Reservation:
			return -1
		case a.Owner.Reservation > b.Owner.Reservation:
			return 1
		default:
			return 0
		}
	})
	return out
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
	for _, entry := range registry.byResv {
		if entry.socket != nil {
			joined = errors.Join(joined, entry.socket.Close())
		}
	}
	clear(registry.byAddr)
	clear(registry.byLease)
	clear(registry.byResvAddr)
	clear(registry.byResv)
	registry.closed = true
	return joined
}
