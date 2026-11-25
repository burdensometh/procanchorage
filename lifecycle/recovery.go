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
		lease, known := next.Lease(instance.Lease)
		if !known || lease.RetiredAt != nil || lease.Service != name || lease.Generation != instance.Generation {
			return fmt.Errorf("cannot recover ownership for service %s generation %d", name, instance.Generation)
		}
		selected, found := next.CurrentOwner(lease.Address)
		if !found || selected.ID != lease.ID {
			return fmt.Errorf("cannot recover owner for prior listener %s", lease.Address)
		}
		owner := socketset.Owner{Service: name, Generation: instance.Generation, Lease: lease.ID}
		bindings = append(bindings, socketset.Binding{Owner: owner, Address: lease.Address})
		engine.recovering[name] = owner
	}
	if err := engine.listeners.FencePrevious(bindings); err != nil {
		return fmt.Errorf("restore listener ownership fences: %w", err)
	}
	return nil
}

func (engine *engine) reconcilePrevious(next *state.Snapshot) (bool, error) {
	changed := false
	for _, name := range graph.Names(engine.recovering) {
		owner := engine.recovering[name]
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
		if err := next.RetireLease(record.Lease, record.Generation, at); err != nil {
			return false, err
		}
		if err := engine.listeners.Release(owner); err != nil {
			return false, fmt.Errorf("release prior owner: %w", err)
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
