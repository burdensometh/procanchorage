package lifecycle2

import (
	"slices"
	"strconv"

	"procanchorage/graph2"
	"procanchorage/runtime"
	"procanchorage/state"
	"procanchorage/state2"
)

// stateIdentity and runtimeObservation alias the native runtime's procfs
// types, which carry no domain semantics and are reused unchanged.
type stateIdentity = state.Identity
type runtimeObservation = runtime.Observation

func slicesReverse[T any](values []T) { slices.Reverse(values) }

func formatCounts(plan graph2.Plan) string {
	return strconv.Itoa(len(plan.Add)) + " added, " +
		strconv.Itoa(len(plan.Changed)) + " changed, " +
		strconv.Itoa(len(plan.Remove)) + " removed"
}

func toV2Identity(id *state.Identity) *state2.Identity {
	if id == nil {
		return nil
	}
	return &state2.Identity{PID: id.PID, StartTicks: id.StartTicks, BootID: id.BootID}
}
