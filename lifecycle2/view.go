package lifecycle2

import (
	"time"

	"procanchorage/graph2"
	"procanchorage/state2"
)

type View struct {
	At          time.Time        `json:"at"`
	Version     int              `json:"version"`
	Revision    uint64           `json:"revision"`
	Supervisor  *state2.Identity `json:"supervisor,omitempty"`
	Order       []graph2.Ref     `json:"order"`
	Services    []ServiceView    `json:"services"`
	Stats       Stats            `json:"stats"`
	LastReceipt uint64           `json:"last_receipt"`
	Stopping    bool             `json:"stopping"`
}

type ServiceView struct {
	Name       graph2.Ref       `json:"name"`
	Desired    bool             `json:"desired"`
	Phase      string           `json:"phase"`
	BlockedBy  []graph2.Ref     `json:"blocked_by,omitempty"`
	Cause      string           `json:"cause,omitempty"`
	Endpoint   string           `json:"endpoint,omitempty"`
	Dependency []graph2.Ref     `json:"after,omitempty"`
	Instance   *state2.Instance `json:"instance,omitempty"`
}

type Stats struct {
	Ticks        uint64 `json:"ticks"`
	ProbeVisits  uint64 `json:"probe_visits"`
	Probes       uint64 `json:"probes"`
	StateCommits uint64 `json:"state_commits"`
	Spawned      uint64 `json:"spawned"`
	Reaped       uint64 `json:"reaped"`
}

func (engine *engine) view() View {
	snap := engine.current
	view := View{
		At: engine.now().UTC(), Version: state2.Version, Supervisor: snap.Supervisor,
		Services: make([]ServiceView, 0), Stats: engine.stats, LastReceipt: snap.LastSequence,
		Stopping: engine.stopping,
	}
	if engine.topology == nil {
		return view
	}
	view.Revision = engine.topology.Revision()
	view.Order = engine.topology.Order()
	for _, ref := range view.Order {
		view.Services = append(view.Services, engine.serviceView(ref))
	}
	return view
}

func (engine *engine) serviceView(ref graph2.Ref) ServiceView {
	spec, _ := engine.topology.Service(ref)
	view := ServiceView{Name: ref, Desired: engine.desired(ref), Phase: "pending", Dependency: engine.topology.Dependencies(ref)}
	instance, hasInstance := engine.current.Instances[ref]
	if hasInstance {
		view.Instance = &instance
		view.Phase = string(instance.Phase)
		view.Cause = instance.Cause
	}
	view.BlockedBy = engine.topology.Blockers(ref, engine.isReady)
	switch {
	case engine.active[ref] != nil:
		if intent, present := engine.intents[ref]; present {
			view.Phase, view.Cause = string(state2.Stopping), intent.cause
		}
		if instance.Phase == state2.Ready && engine.isReady(ref) {
			view.Endpoint = engine.active[ref].binding.Address
		}
	case engine.isRecovering(ref):
		view.Phase, view.Cause = "recovering", "awaiting termination of previous owned identity"
	case spec.Disabled:
		view.Phase, view.Cause = "disabled", "disabled by manifest"
	case !view.Desired:
		view.Phase, view.Cause = "paused", "paused by operator"
	case len(view.BlockedBy) > 0 && (!hasInstance || instance.Phase == state2.Exited):
		view.Phase, view.Cause = "blocked", "waiting for ready dependencies"
	}
	return view
}

type TopologyView struct {
	Revision uint64         `json:"revision"`
	Order    []graph2.Ref   `json:"order"`
	Waves    [][]graph2.Ref `json:"waves"`
	Edges    []graph2.Edge  `json:"edges"`
}

func (engine *engine) topologyView() TopologyView {
	if engine.topology == nil {
		return TopologyView{}
	}
	topology := engine.topology
	return TopologyView{Revision: topology.Revision(), Order: topology.Order(), Waves: topology.Waves(), Edges: topology.Edges()}
}

func (engine *engine) observe(ref graph2.Ref) (runtimeObservation, error) {
	child, exists := engine.active[ref]
	if !exists {
		return runtimeObservation{}, newProblem("not-running", "service has no supervised process")
	}
	observation, err := engine.inspector.Read(child.process.Identity().PID)
	if err != nil || observation.Identity != child.process.Identity() || !observation.Alive() {
		return runtimeObservation{}, newProblem("not-running", "current supervised process identity is no longer live")
	}
	return observation, nil
}
