package lifecycle

import (
	"errors"
	"fmt"

	"procanchorage/graph"
	"procanchorage/socketset"
	"procanchorage/state"
)

func (engine *engine) fencePrevious(next *state.Snapshot) error {
	bindings := make([]socketset.Binding, 0)
	for _, name := range graph.Names(next.Instances) {
		instance := next.Instances[name]
		if !instance.Phase.Active() {
			if !engine.topology.Has(name) {
				delete(next.Instances, name)
			}
			continue
		}
		leases, err := engine.recoverLeases(next, name, instance)
		if err != nil {
			return err
		}
		owners := make([]socketset.Owner, len(leases))
		for i, lease := range leases {
			owner := socketset.Owner{Service: name, Generation: instance.Generation, Lease: lease.ID}
			bindings = append(bindings, socketset.Binding{
				Owner: owner, Address: lease.Address, Endpoint: lease.Endpoint, Primary: lease.Primary,
			})
			owners[i] = owner
		}
		engine.recovering[name] = owners
	}
	if err := engine.listeners.FencePrevious(bindings); err != nil {
		return fmt.Errorf("restore listener ownership fences: %w", err)
	}
	return nil
}

// recoverLeases returns the ordered live leases of a recovered instance and
// verifies each recorded address is still owned by that lease alone.
func (engine *engine) recoverLeases(next *state.Snapshot, name string, instance state.Instance) ([]state.Lease, error) {
	ids := instance.LeaseIDs()
	if len(ids) == 0 {
		return nil, fmt.Errorf("cannot recover ownership for service %s generation %d", name, instance.Generation)
	}
	leases := make([]state.Lease, 0, len(ids))
	for _, id := range ids {
		lease, known := next.Lease(id)
		if !known || lease.RetiredAt != nil || lease.Service != name || lease.Generation != instance.Generation {
			return nil, fmt.Errorf("cannot recover ownership for service %s generation %d", name, instance.Generation)
		}
		selected, found := next.CurrentOwner(lease.Address)
		if !found || selected.ID != lease.ID {
			return nil, fmt.Errorf("cannot recover owner for prior listener %s", lease.Address)
		}
		leases = append(leases, lease)
	}
	return leases, nil
}

func (engine *engine) reconcilePrevious(next *state.Snapshot) (bool, error) {
	changed := false
	for _, name := range graph.Names(engine.recovering) {
		owners := engine.recovering[name]
		record := next.Instances[name]
		if record.Identity == nil {
			return false, errors.New("prior ownership fence lost its recorded process identity")
		}
		live, err := engine.inspector.Matches(*record.Identity)
		if err != nil {
			return false, fmt.Errorf("check prior generation %d for %s: %w", record.Generation, name, err)
		}
		if live {
			// A v1 supervisor has no transferable process handle. Wait to
			// observe exit, and never signal using a persisted numeric PID.
			continue
		}
		at := engine.now()
		ids := make([]uint64, len(owners))
		for i, owner := range owners {
			ids[i] = owner.Lease
		}
		if err := next.RetireLeases(ids, record.Generation, at); err != nil {
			return false, err
		}
		for _, owner := range owners {
			if err := engine.listeners.Release(owner); err != nil {
				return false, fmt.Errorf("release prior owner: %w", err)
			}
		}
		record.Phase, record.Cause = state.Exited, "previous-child-no-longer-active"
		record.FinishedAt, record.RetryAt = state.Time(at), nil
		next.Record("recovered-exit", at, record)
		if !engine.topology.Has(name) {
			delete(next.Instances, name)
		}
		delete(engine.recovering, name)
		changed = true
	}
	return changed, nil
}

func (engine *engine) isRecovering(name string) bool {
	_, exists := engine.recovering[name]
	return exists
}
