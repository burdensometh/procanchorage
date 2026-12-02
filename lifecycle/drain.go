package lifecycle

import (
	"context"
	"fmt"
	"slices"

	"procanchorage/graph"
	"procanchorage/state"
)

// DrainRequest names the explicit maintenance scope for one drain operation.
type DrainRequest struct {
	Services []string `json:"services"`
}

// DrainResult reports the accepted drain scope, the targets that drain in
// consumers-before-dependencies order, and the in-scope dependencies
// preserved for consumers outside the scope, each with its reason.
type DrainResult struct {
	Scope       []string                 `json:"scope"`
	Draining    []string                 `json:"draining"`
	Protected   []state.ProtectedService `json:"protected,omitempty"`
	Changed     bool                     `json:"changed"`
	LastReceipt uint64                   `json:"last_receipt"`
}

// Drain accepts one explicitly listed set of services as a maintenance stop
// scope. In-scope dependencies still serving active out-of-scope consumers
// are preserved, and that protection propagates along dependency chains that
// are still running. The intent is persisted as a whole before any stop is
// dispatched, so a restart keeps the scope and the protection outcome.
func (supervisor *Supervisor) Drain(ctx context.Context, names []string) (DrainResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (DrainResult, error) { return engine.drain(names) })
}

func (engine *engine) drain(names []string) (DrainResult, error) {
	result := DrainResult{LastReceipt: engine.current.LastSequence}
	if len(names) == 0 {
		return result, newProblem("bad-request", "drain requires at least one service")
	}
	seen := make(map[string]bool, len(names))
	scope := make([]string, 0, len(names))
	for _, name := range names {
		if !graph.ValidName(name) {
			return result, newProblem("bad-request", fmt.Sprintf("invalid service name %q", name))
		}
		if seen[name] {
			continue
		}
		if !engine.topology.Has(name) {
			return result, newProblem("not-found", fmt.Sprintf("service %s is absent from the active manifest", name))
		}
		seen[name] = true
		scope = append(scope, name)
	}
	slices.Sort(scope)
	protected := engine.computeProtection(scope)
	intent := state.DrainIntent{
		At: engine.now().UTC(), Revision: engine.topology.Revision(), Scope: scope, Protected: protected,
	}
	result.Scope, result.Protected = scope, protected
	result.Draining = engine.drainOrder(scope, protected)
	if current := engine.current.Drain; current != nil &&
		slices.Equal(current.Scope, intent.Scope) && slices.Equal(current.Protected, intent.Protected) {
		return result, nil
	}
	next := engine.current.Clone()
	next.Drain = &intent
	next.Append(state.Receipt{
		At: engine.now(), Kind: "operator-drained", Revision: engine.topology.Revision(),
		Cause: fmt.Sprintf("%d scoped, %d draining, %d protected", len(scope), len(result.Draining), len(protected)),
	})
	if err := engine.save(next); err != nil {
		return DrainResult{}, err
	}
	result.Changed, result.LastReceipt = true, next.LastSequence
	for _, name := range result.Draining {
		engine.wantStop(name, stopIntent{cause: "operator-drained"})
	}
	return result, nil
}

// computeProtection finds the in-scope services that must keep running: a
// live consumer outside the scope holds its dependencies, and a live consumer
// that is itself preserved holds them too, so protection propagates along
// dependency chains that are still running.
func (engine *engine) computeProtection(scope []string) []state.ProtectedService {
	inScope := make(map[string]bool, len(scope))
	for _, name := range scope {
		inScope[name] = true
	}
	held := make(map[string]string)
	for changed := true; changed; {
		changed = false
		for _, name := range scope {
			if _, ok := held[name]; ok {
				continue
			}
			for _, consumer := range graph.Names(engine.active) {
				if !slices.Contains(engine.active[consumer].spec.After, name) {
					continue
				}
				var reason string
				switch {
				case !inScope[consumer]:
					reason = fmt.Sprintf("still serving active consumer %q outside the drain scope", consumer)
				case held[consumer] != "":
					reason = fmt.Sprintf("still serving protected service %q", consumer)
				default:
					continue
				}
				held[name] = reason
				changed = true
				break
			}
		}
	}
	var protected []state.ProtectedService
	for _, name := range scope {
		if reason, ok := held[name]; ok {
			protected = append(protected, state.ProtectedService{Service: name, Reason: reason})
		}
	}
	return protected
}

// drainOrder lists the unprotected scope members in consumers-before-
// dependencies order, matching the stop sequence the engine applies.
func (engine *engine) drainOrder(scope []string, protected []state.ProtectedService) []string {
	held := make(map[string]bool, len(protected))
	for _, entry := range protected {
		held[entry.Service] = true
	}
	inScope := make(map[string]bool, len(scope))
	for _, name := range scope {
		inScope[name] = true
	}
	draining := make([]string, 0, len(scope))
	for _, name := range engine.topology.ReverseOrder() {
		if inScope[name] && !held[name] {
			draining = append(draining, name)
		}
	}
	return draining
}
