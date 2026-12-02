package lifecycle2

import (
	"errors"
	"fmt"

	"procanchorage/graph2"
	"procanchorage/socketset2"
	"procanchorage/state2"
)

func (engine *engine) fencePrevious(next *state2.Snapshot) error {
	bindings := make([]socketset2.Binding, 0)
	for ref, instance := range next.Instances {
		if !instance.Phase.Active() {
			if !engine.topology.Has(ref) {
				delete(next.Instances, ref)
			}
			continue
		}
		lease, known := next.Lease(instance.Lease)
		if !known || lease.RetiredAt != nil || lease.Service.Ref() != ref || lease.Generation != instance.Generation {
			return fmt.Errorf("cannot recover ownership for service %s generation %d", ref, instance.Generation)
		}
		selected, found := next.CurrentOwner(lease.Address)
		if !found || selected.ID != lease.ID {
			return fmt.Errorf("cannot recover owner for prior listener %s", lease.Address)
		}
		owner := socketset2.Owner{Service: ref, Generation: instance.Generation, Lease: lease.ID}
		bindings = append(bindings, socketset2.Binding{Owner: owner, Address: lease.Address})
		engine.recovering[ref] = owner
	}
	if err := engine.listeners.FencePrevious(bindings); err != nil {
		return fmt.Errorf("restore listener ownership fences: %w", err)
	}
	return nil
}

func (engine *engine) reconcilePrevious(next *state2.Snapshot) (bool, error) {
	changed := false
	for ref, owner := range engine.recovering {
		record := next.Instances[ref]
		if record.Identity == nil {
			return false, errors.New("prior ownership fence lost its recorded process identity")
		}
		live, err := engine.inspector.Matches(toV1Identity(*record.Identity))
		if err != nil {
			return false, fmt.Errorf("check prior generation %d for %s: %w", record.Generation, ref, err)
		}
		if live {
			// A supervisor has no transferable process handle. Wait to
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
		record.Phase, record.Cause = state2.Exited, "previous-child-no-longer-active"
		record.FinishedAt, record.RetryAt = state2.Time(at), nil
		next.Record("recovered-exit", at, record)
		if !engine.topology.Has(ref) {
			delete(next.Instances, ref)
		}
		delete(engine.recovering, ref)
		changed = true
	}
	return changed, nil
}

func (engine *engine) isRecovering(ref graph2.Ref) bool {
	_, exists := engine.recovering[ref]
	return exists
}
