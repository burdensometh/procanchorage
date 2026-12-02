package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"

	"procanchorage/graph"
	"procanchorage/socketset"
	"procanchorage/state"
)

func parseLoopback(raw string) (netip.AddrPort, error) {
	address, err := netip.ParseAddrPort(raw)
	if err != nil || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
		return netip.AddrPort{}, errors.New("listen must be a numeric loopback IP and port")
	}
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port()), nil
}

// checkReservationManifest enforces the pause-to-resume pinning contract:
// every durable reservation keeps its (service, fixed-address) identity until
// the operator explicitly releases it. A revision that removes the reserved
// service or moves its endpoint onto another service is rejected before it is
// committed, so plan and apply share the same guard.
func checkReservationManifest(snap state.Snapshot, manifest graph.Manifest) error {
	for _, reservation := range snap.Reservations {
		service, exists := manifest.Services[reservation.Service]
		if !exists {
			return newProblem("reservation-conflict", fmt.Sprintf(
				"service %q is paused with loopback endpoint %s reserved (reservation %d); release the reservation before removing the service",
				reservation.Service, reservation.Address, reservation.ID))
		}
		if service.Listen != reservation.Address {
			return newProblem("reservation-conflict", fmt.Sprintf(
				"service %q holds reserved endpoint %s (reservation %d) but the manifest assigns it %s; release the reservation before changing the listener or moving the address to another service",
				reservation.Service, reservation.Address, reservation.ID, service.Listen))
		}
	}
	return nil
}

// reservationKeepRequested reports whether a pause action should establish or
// refresh a port reservation: the operator asked for it, or the service's
// manifest declares reserve_on_pause. Only fixed (non-ephemeral) ports can be
// reserved.
func reservationKeepRequested(spec graph.Service, explicit bool) (bool, error) {
	if !explicit && !spec.ReserveOnPause {
		return false, nil
	}
	address, err := parseLoopback(spec.Listen)
	if err != nil {
		return false, newProblem("invalid-manifest", err.Error())
	}
	if address.Port() == 0 {
		return false, newProblem("bad-request",
			"port retention requires a declared fixed loopback port; "+spec.Listen+" allocates an ephemeral port")
	}
	return true, nil
}

// addReservationIntent records a requested reservation in next. It is
// idempotent for a service that already has an active reservation. The
// runtime socket is bound later by reconcileReservations once the previous
// child has drained, or during bootstrap rebuild.
func (engine *engine) addReservationIntent(next *state.Snapshot, name, reason string) (*state.Reservation, error) {
	spec, found := engine.topology.Service(name)
	if !found {
		return nil, newProblem("not-found", "service is absent from the active manifest")
	}
	keep, err := reservationKeepRequested(spec, true)
	if err != nil {
		return nil, err
	}
	if !keep {
		return nil, nil
	}
	if existing, ok := next.ReservationByService(name); ok {
		return &existing, nil
	}
	if next.LastReservation == ^uint64(0) {
		return nil, errors.New("reservation counter is exhausted")
	}
	at := engine.now().UTC()
	reservation := state.Reservation{
		ID:        next.LastReservation + 1,
		Service:   name,
		Address:   spec.Listen,
		Status:    state.ReservationRequested,
		Reason:    reason,
		CreatedAt: at,
		UpdatedAt: at,
	}
	next.AddReservation(reservation)
	next.Append(state.Receipt{
		Kind: "reservation-requested", At: at, Service: name,
		Reservation: reservation.ID, Revision: engine.topology.Revision(),
		Cause: "operator requested port retention while paused",
	})
	return &reservation, nil
}

// rebuildReservations restores every durable reservation in a freshly opened
// supervisor process by binding the held sockets. A bind failure (typically
// an external process occupying the endpoint during the downtime gap) marks
// the reservation conflict and records a receipt; the service remains paused
// and the supervisor keeps running so the conflict is observable.
func (engine *engine) rebuildReservations(ctx context.Context, next *state.Snapshot) error {
	at := engine.now()
	for i := range next.Reservations {
		reservation := &next.Reservations[i]
		if engine.isRecovering(reservation.Service) {
			// The prior child birth is still being fenced through its lease;
			// its address is owned by recovery until the exit is observed.
			continue
		}
		owner := socketset.ReservationOwner{Service: reservation.Service, Reservation: reservation.ID}
		binding, err := engine.listeners.Reserve(ctx, reservation.Address, owner)
		if err != nil {
			detail := err.Error()
			if reservation.Status != state.ReservationConflict || reservation.Conflict != detail {
				reservation.Status = state.ReservationConflict
				reservation.Conflict = detail
				reservation.UpdatedAt = at.UTC()
				next.Append(state.Receipt{
					Kind: "reservation-conflict", At: at, Service: reservation.Service,
					Reservation: reservation.ID, Cause: detail,
				})
			}
			continue
		}
		reservation.Address = binding.Address
		reservation.Conflict = ""
		reservation.Status = state.ReservationHeld
		reservation.UpdatedAt = at.UTC()
		next.Append(state.Receipt{
			Kind: "reservation-held", At: at, Service: reservation.Service,
			Reservation: reservation.ID, Cause: "reservation rebuilt when the supervisor reopened",
		})
	}
	return nil
}

// reconcileReservations advances runtime reservation state on each tick:
// requested reservations bind after their child has drained, and conflicted
// reservations retry the bind so a freed endpoint is re-claimed without an
// operator restart. State is committed only when something changed.
func (engine *engine) reconcileReservations(ctx context.Context) error {
	if len(engine.current.Reservations) == 0 {
		return nil
	}
	next := engine.current.Clone()
	changed := false
	at := engine.now()
	for i := range next.Reservations {
		reservation := &next.Reservations[i]
		if engine.active[reservation.Service] != nil || engine.isRecovering(reservation.Service) {
			continue
		}
		owner := socketset.ReservationOwner{Service: reservation.Service, Reservation: reservation.ID}
		if reservation.Status == state.ReservationHeld && engine.listeners.ReservationRegistered(owner) {
			continue
		}
		binding, err := engine.listeners.Reserve(ctx, reservation.Address, owner)
		if err != nil {
			detail := err.Error()
			if reservation.Status == state.ReservationConflict && reservation.Conflict == detail {
				continue
			}
			reservation.Status = state.ReservationConflict
			reservation.Conflict = detail
			reservation.UpdatedAt = at.UTC()
			next.Append(state.Receipt{
				Kind: "reservation-conflict", At: at, Service: reservation.Service,
				Reservation: reservation.ID, Cause: detail,
			})
			changed = true
			continue
		}
		wasConflict := reservation.Status == state.ReservationConflict
		reservation.Address = binding.Address
		reservation.Conflict = ""
		reservation.Status = state.ReservationHeld
		reservation.UpdatedAt = at.UTC()
		cause := "port reservation held while service is paused"
		if wasConflict {
			cause = "reservation conflict cleared; endpoint bound again"
		}
		next.Append(state.Receipt{
			Kind: "reservation-held", At: at, Service: reservation.Service,
			Reservation: reservation.ID, Cause: cause,
		})
		changed = true
	}
	if !changed {
		return nil
	}
	return engine.save(next)
}

// releaseReservation drops a reservation while leaving the service paused. The
// held socket is closed after the durable removal commits, which lets a later
// manifest assign the endpoint to another service.
func (engine *engine) releaseReservation(name string) (OperatorResult, error) {
	result := OperatorResult{Service: name, Paused: true, LastReceipt: engine.current.LastSequence}
	if !engine.topology.Has(name) {
		return result, newProblem("not-found", "service is absent from the active manifest")
	}
	reservation, exists := engine.current.ReservationByService(name)
	if !exists {
		return result, nil
	}
	next := engine.current.Clone()
	next.RemoveReservation(reservation.ID)
	// Releasing the pin does not resume the service: operator intent stays
	// paused so the service remains deactivated.
	next.Paused[name] = true
	at := engine.now()
	next.Append(state.Receipt{
		Kind: "reservation-released", At: at, Service: name,
		Reservation: reservation.ID, Revision: engine.topology.Revision(),
		Cause: "operator released the port reservation",
	})
	if err := engine.save(next); err != nil {
		return result, err
	}
	if err := engine.listeners.ReleaseReservation(socketset.ReservationOwner{
		Service: name, Reservation: reservation.ID,
	}); err != nil {
		return result, err
	}
	result.Changed = true
	result.LastReceipt = next.LastSequence
	return result, nil
}

func (engine *engine) reservations() []state.Reservation {
	return slices.Clone(engine.current.Reservations)
}
