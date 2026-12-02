package lifecycle

import (
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

type View struct {
	At          time.Time       `json:"at"`
	Version     int             `json:"version"`
	Revision    uint64          `json:"revision"`
	Supervisor  *state.Identity `json:"supervisor,omitempty"`
	Order       []string        `json:"order"`
	Services    []ServiceView   `json:"services"`
	Stats       Stats           `json:"stats"`
	LastReceipt uint64          `json:"last_receipt"`
	Stopping    bool            `json:"stopping"`
}

type ServiceView struct {
	Name       string             `json:"name"`
	Desired    bool               `json:"desired"`
	Phase      string             `json:"phase"`
	BlockedBy  []string           `json:"blocked_by,omitempty"`
	Cause      string             `json:"cause,omitempty"`
	Endpoint   string             `json:"endpoint,omitempty"`
	Dependency []string           `json:"after,omitempty"`
	Budget     *RestartBudgetView `json:"restart_budget,omitempty"`
	Instance   *state.Instance    `json:"instance,omitempty"`
}

// RestartBudgetView reports the durable rolling restart budget for one service.
type RestartBudgetView struct {
	Limit           int        `json:"limit"`
	WindowMS        int        `json:"window_ms"`
	Used            int        `json:"used"`
	Available       int        `json:"available"`
	EarliestRelease *time.Time `json:"earliest_release_at,omitempty"`
	Suppressed      bool       `json:"suppressed"`
	SuppressedCause string     `json:"suppressed_cause,omitempty"`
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
		At: engine.now().UTC(), Version: state.Version, Supervisor: snap.Supervisor,
		Services: make([]ServiceView, 0), Stats: engine.stats, LastReceipt: snap.LastSequence,
		Stopping: engine.stopping,
	}
	if engine.topology == nil {
		return view
	}
	view.Revision = engine.topology.Revision()
	view.Order = engine.topology.Order()
	for _, name := range view.Order {
		view.Services = append(view.Services, engine.serviceView(name))
	}
	return view
}

func (engine *engine) serviceView(name string) ServiceView {
	spec, _ := engine.topology.Service(name)
	view := ServiceView{Name: name, Desired: engine.desired(name), Phase: "pending", Dependency: engine.topology.Dependencies(name)}
	instance, hasInstance := engine.current.Instances[name]
	if hasInstance {
		view.Instance = &instance
		view.Phase = string(instance.Phase)
		view.Cause = instance.Cause
	}
	if spec.Restart.Budget != nil {
		view.Budget = engine.budgetView(name, spec, instance, hasInstance)
	}
	view.BlockedBy = engine.topology.Blockers(name, engine.isReady)
	switch {
	case engine.active[name] != nil:
		if intent, present := engine.intents[name]; present {
			view.Phase, view.Cause = string(state.Stopping), intent.cause
		}
		if instance.Phase == state.Ready && engine.isReady(name) {
			view.Endpoint = engine.active[name].binding.Address
		}
	case engine.isRecovering(name):
		view.Phase, view.Cause = "recovering", "awaiting termination of previous owned identity"
	case spec.Disabled:
		view.Phase, view.Cause = "disabled", "disabled by manifest"
	case !view.Desired:
		view.Phase, view.Cause = "paused", "paused by operator"
	case len(view.BlockedBy) > 0 && (!hasInstance || instance.Phase == state.Exited):
		view.Phase, view.Cause = "blocked", "waiting for ready dependencies"
	}
	return view
}

type TopologyView struct {
	Revision uint64       `json:"revision"`
	Order    []string     `json:"order"`
	Waves    [][]string   `json:"waves"`
	Edges    []graph.Edge `json:"edges"`
}

func (engine *engine) topologyView() TopologyView {
	if engine.topology == nil {
		return TopologyView{}
	}
	graph := engine.topology
	return TopologyView{Revision: graph.Revision(), Order: graph.Order(), Waves: graph.Waves(), Edges: graph.Edges()}
}

func (engine *engine) observe(name string) (runtime.Observation, error) {
	child, exists := engine.active[name]
	if !exists {
		return runtime.Observation{}, newProblem("not-running", "service has no supervised process")
	}
	observation, err := engine.inspector.Read(child.process.Identity().PID)
	if err != nil || observation.Identity != child.process.Identity() || !observation.Alive() {
		return runtime.Observation{}, newProblem("not-running", "current supervised process identity is no longer live")
	}
	return observation, nil
}
