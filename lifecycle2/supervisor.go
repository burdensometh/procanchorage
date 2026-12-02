// Package lifecycle2 runs the version 2 supervisor. It is the domain-aware
// counterpart of the native lifecycle package: every service identity is a
// graph2.Ref and the durable document is a state2.Snapshot.
package lifecycle2

import (
	"context"
	"errors"
	"os"
	"time"

	"procanchorage/graph2"
	"procanchorage/health2"
	"procanchorage/runtime2"
	"procanchorage/socketset2"
	"procanchorage/state2"
)

type Problem struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

func (problem *Problem) Error() string { return problem.Message }

func newProblem(kind, message string) *Problem { return &Problem{kind, message} }

var ErrUnavailable = newProblem("unavailable", "supervisor has stopped")

type Journal interface {
	Snapshot() state2.Snapshot
	Save(state2.Snapshot) error
}

type Options struct {
	Clock  Clock
	Limits Limits
}

type Supervisor struct {
	in     chan request
	done   chan struct{}
	cancel context.CancelFunc
	err    error
}

type request struct {
	ctx   context.Context
	fn    func(*engine) (any, error)
	reply chan response
}

type response struct {
	result any
	err    error
}

type child struct {
	process  *runtime2.Child
	binding  socketset2.Binding
	spec     graph2.Service
	schedule health2.Schedule
	deadline time.Time
	killed   bool
}

type stopIntent struct {
	cause   string
	failure bool
}

type engine struct {
	journal    Journal
	clock      Clock
	limits     Limits
	current    state2.Snapshot
	topology   *graph2.Topology
	inspector  runtime2.Inspector
	probe      *health2.Probe
	listeners  *socketset2.Registry
	logs       *runtime2.Logs
	active     map[graph2.Ref]*child
	intents    map[graph2.Ref]stopIntent
	recovering map[graph2.Ref]socketset2.Owner
	stats      Stats
	stopping   bool
}

func Start(ctx context.Context, journal Journal, initial *graph2.Manifest, options Options) (*Supervisor, error) {
	options.Limits = options.Limits.withDefaults()
	if options.Limits.Tick < 5*time.Millisecond || options.Limits.Tick > time.Second {
		return nil, errors.New("tick must be between 5ms and 1s")
	}
	if options.Clock == nil {
		options.Clock = wallClock{}
	}
	inspector, err := runtime2.LinuxInspector()
	if err != nil {
		return nil, err
	}
	engine := &engine{
		journal: journal, clock: options.Clock, limits: options.Limits,
		inspector: inspector, probe: health2.New(), listeners: socketset2.New(), logs: runtime2.NewLogs(),
		active: make(map[graph2.Ref]*child), intents: make(map[graph2.Ref]stopIntent),
		recovering: make(map[graph2.Ref]socketset2.Owner),
		current:    journal.Snapshot(),
	}
	if err := engine.bootstrap(initial); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(ctx)
	supervisor := &Supervisor{in: make(chan request), done: make(chan struct{}), cancel: cancel}
	go func() {
		defer cancel()
		supervisor.err = engine.loop(ctx, supervisor.in)
		close(supervisor.done)
	}()
	return supervisor, nil
}

func (engine *engine) bootstrap(initial *graph2.Manifest) error {
	next := engine.current.Clone()
	owner, err := engine.inspector.Read(os.Getpid())
	if err != nil {
		return err
	}
	identity := state2.Identity{PID: owner.Identity.PID, StartTicks: owner.Identity.StartTicks, BootID: owner.Identity.BootID}
	if next.Supervisor != nil {
		live, err := engine.inspector.Matches(toV1Identity(*next.Supervisor))
		if err != nil || live {
			return errors.New("previous supervisor identity is still active or cannot be verified")
		}
	}
	next.Supervisor = &identity
	if next.Manifest != nil {
		engine.topology, err = graph2.Build(*next.Manifest)
		if err != nil {
			return err
		}
	}
	if initial != nil {
		normalized, err := graph2.Normalize(*initial)
		if err != nil {
			return err
		}
		topology, err := graph2.Build(normalized)
		if err != nil {
			return err
		}
		plan, err := graph2.Compare(engine.topology, topology)
		if err != nil {
			return err
		}
		if plan.To != plan.From {
			next.SetManifest(normalized)
			engine.topology = topology
			engine.recordManifest(&next, plan)
		}
	}
	if engine.topology == nil {
		return errors.New("first start requires a service manifest")
	}

	if err := engine.fencePrevious(&next); err != nil {
		return err
	}
	next.Append(state2.Receipt{
		At: engine.now(), Kind: "supervisor-opened", Revision: engine.topology.Revision(), Identity: &identity,
	})
	mutated, err := engine.reconcilePrevious(&next)
	if err != nil {
		return err
	}
	if mutated {
		next.PruneLeases()
	}
	return engine.save(next)
}

func toV1Identity(id state2.Identity) stateIdentity {
	return stateIdentity{PID: id.PID, StartTicks: id.StartTicks, BootID: id.BootID}
}

func (engine *engine) now() time.Time { return engine.clock.Now() }

type writeFailure struct{ cause error }

func (failure *writeFailure) Error() string { return "commit v2 state: " + failure.cause.Error() }
func (failure *writeFailure) Unwrap() error { return failure.cause }

func (engine *engine) save(next state2.Snapshot) error {
	if err := engine.journal.Save(next); err != nil {
		return &writeFailure{err}
	}
	engine.current = next
	engine.stats.StateCommits++
	return nil
}

func (engine *engine) loop(ctx context.Context, input <-chan request) (result error) {
	defer func() {
		result = errors.Join(result, engine.shutdown(result != nil), engine.listeners.Close())
	}()
	tick := time.NewTicker(engine.limits.Tick)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case req := <-input:
			if req.ctx.Err() != nil {
				req.reply <- response{err: req.ctx.Err()}
				continue
			}
			value, err := req.fn(engine)
			req.reply <- response{result: value, err: err}
			var failure *writeFailure
			if errors.As(err, &failure) {
				return err
			}
		case <-tick.C:
			if err := engine.step(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (supervisor *Supervisor) Close() error {
	supervisor.cancel()
	<-supervisor.done
	return supervisor.err
}

func (supervisor *Supervisor) Done() <-chan struct{} { return supervisor.done }

func (supervisor *Supervisor) Wait() error {
	<-supervisor.done
	return supervisor.err
}

func invoke[T any](ctx context.Context, supervisor *Supervisor, action func(*engine) (T, error)) (T, error) {
	var zero T
	req := request{ctx: ctx, reply: make(chan response, 1), fn: func(engine *engine) (any, error) {
		result, err := action(engine)
		return result, err
	}}
	select {
	case supervisor.in <- req:
	case <-supervisor.done:
		return zero, ErrUnavailable
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	select {
	case value := <-req.reply:
		if value.err != nil {
			return zero, value.err
		}
		return value.result.(T), nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (supervisor *Supervisor) Status(ctx context.Context) (View, error) {
	return invoke(ctx, supervisor, func(engine *engine) (View, error) { return engine.view(), nil })
}

func (supervisor *Supervisor) Snapshot(ctx context.Context) (state2.Snapshot, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state2.Snapshot, error) { return engine.current.Clone(), nil })
}

func (supervisor *Supervisor) History(ctx context.Context, query state2.HistoryQuery) (state2.HistoryPage, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state2.HistoryPage, error) {
		return engine.current.History(query), nil
	})
}

func (supervisor *Supervisor) Listeners(ctx context.Context, query state2.ListenerQuery) (state2.ListenerPage, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state2.ListenerPage, error) {
		return engine.current.Listeners(query), nil
	})
}

func (supervisor *Supervisor) Owner(ctx context.Context, address string) (state2.Lease, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state2.Lease, error) {
		lease, found := engine.current.CurrentOwner(address)
		if !found {
			return state2.Lease{}, newProblem("not-found", "endpoint has no current listener owner")
		}
		return lease, nil
	})
}

func (supervisor *Supervisor) Topology(ctx context.Context) (TopologyView, error) {
	return invoke(ctx, supervisor, func(engine *engine) (TopologyView, error) { return engine.topologyView(), nil })
}

func (supervisor *Supervisor) Process(ctx context.Context, ref graph2.Ref) (runtimeObservation, error) {
	return invoke(ctx, supervisor, func(engine *engine) (runtimeObservation, error) { return engine.observe(ref) })
}

func (supervisor *Supervisor) Logs(ctx context.Context, ref graph2.Ref, generation, after uint64) (runtime2.LogPage, error) {
	return invoke(ctx, supervisor, func(engine *engine) (runtime2.LogPage, error) {
		page, err := engine.logs.Page(ref, generation, after)
		if errors.Is(err, runtime2.ErrNoLog) {
			err = newProblem("not-found", err.Error())
		}
		return page, err
	})
}

func (supervisor *Supervisor) Plan(ctx context.Context, manifest graph2.Manifest) (graph2.Plan, error) {
	return invoke(ctx, supervisor, func(engine *engine) (graph2.Plan, error) {
		_, _, plan, err := engine.plan(manifest)
		return plan, err
	})
}

func (supervisor *Supervisor) Apply(ctx context.Context, manifest graph2.Manifest) (graph2.Plan, error) {
	return invoke(ctx, supervisor, func(engine *engine) (graph2.Plan, error) { return engine.apply(manifest) })
}

type OperatorResult struct {
	Service     graph2.Ref   `json:"service"`
	Paused      bool         `json:"paused"`
	Changed     bool         `json:"changed"`
	Affected    []graph2.Ref `json:"affected,omitempty"`
	LastReceipt uint64       `json:"last_receipt"`
}

func (supervisor *Supervisor) Pause(ctx context.Context, ref graph2.Ref) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) { return engine.pause(ref, true) })
}

func (supervisor *Supervisor) Resume(ctx context.Context, ref graph2.Ref) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) { return engine.pause(ref, false) })
}

func (engine *engine) plan(input graph2.Manifest) (graph2.Manifest, *graph2.Topology, graph2.Plan, error) {
	normalized, err := graph2.Normalize(input)
	if err != nil {
		return graph2.Manifest{}, nil, graph2.Plan{}, newProblem("invalid-manifest", err.Error())
	}
	topology, err := graph2.Build(normalized)
	if err != nil {
		return graph2.Manifest{}, nil, graph2.Plan{}, newProblem("invalid-topology", err.Error())
	}
	plan, err := graph2.Compare(engine.topology, topology)
	if err != nil {
		return graph2.Manifest{}, nil, graph2.Plan{}, newProblem("revision-conflict", err.Error())
	}
	return normalized, topology, plan, nil
}

func (engine *engine) recordManifest(next *state2.Snapshot, plan graph2.Plan) {
	next.Append(state2.Receipt{
		At: engine.now(), Kind: "manifest-applied", Revision: plan.To,
		Cause: formatCounts(plan),
	})
	for _, ref := range plan.Release {
		instance, exists := next.Instances[ref]
		if exists && !instance.Phase.Active() {
			engine.makeEligible(next, instance)
		}
	}
}

func (engine *engine) apply(input graph2.Manifest) (graph2.Plan, error) {
	manifest, topology, plan, err := engine.plan(input)
	if err != nil || plan.From == plan.To {
		return plan, err
	}
	next := engine.current.Clone()
	next.SetManifest(manifest)
	engine.recordManifest(&next, plan)
	for _, ref := range plan.Remove {
		if instance, exists := next.Instances[ref]; exists && !instance.Phase.Active() {
			delete(next.Instances, ref)
		}
	}
	if err := engine.save(next); err != nil {
		return graph2.Plan{}, err
	}
	engine.topology = topology
	for _, ref := range plan.Stop {
		engine.wantStop(ref, stopIntent{cause: "manifest-changed"})
	}
	return plan, nil
}

func (engine *engine) pause(ref graph2.Ref, paused bool) (OperatorResult, error) {
	result := OperatorResult{Service: ref, Paused: paused, LastReceipt: engine.current.LastSequence}
	if !engine.topology.Has(ref) {
		return result, newProblem("not-found", "service is absent from the active manifest")
	}
	next := engine.current.Clone()
	current := next.Paused[ref]
	instance, known := next.Instances[ref]
	reset := !paused && known && (instance.Phase == state2.Halted || instance.Phase == state2.Backoff)
	if current == paused && !reset {
		return result, nil
	}
	event := "operator-resumed"
	if paused {
		next.Paused[ref] = true
		event = "operator-paused"
	} else {
		delete(next.Paused, ref)
		if reset {
			engine.makeEligible(&next, instance)
		}
	}
	next.Append(state2.Receipt{Kind: event, At: engine.now(), Service: state2.AsRef(ref), Revision: engine.topology.Revision()})
	if err := engine.save(next); err != nil {
		return result, err
	}
	result.Changed, result.LastReceipt = true, next.LastSequence
	if paused {
		closure := engine.topology.DependentsClosure([]graph2.Ref{ref})
		for _, affected := range engine.topology.ReverseOrder() {
			if closure[affected] {
				result.Affected = append(result.Affected, affected)
				engine.wantStop(affected, stopIntent{cause: event})
			}
		}
	} else {
		result.Affected = []graph2.Ref{ref}
	}
	return result, nil
}

func (engine *engine) makeEligible(snapshot *state2.Snapshot, instance state2.Instance) {
	instance.Phase, instance.RetryAt, instance.Failures = state2.Exited, nil, 0
	snapshot.Record("eligible", engine.now(), instance)
}

func (engine *engine) desired(ref graph2.Ref) bool {
	service, found := engine.topology.Service(ref)
	return found && !service.Disabled && !engine.current.Paused[ref]
}

func (engine *engine) isReady(ref graph2.Ref) bool {
	active := engine.active[ref]
	if active == nil || engine.intendsStop(ref) || engine.current.Instances[ref].Phase != state2.Ready {
		return false
	}
	_, exited := active.process.CurrentExit()
	return !exited
}

func (engine *engine) wantStop(ref graph2.Ref, stop stopIntent) {
	if engine.active[ref] != nil && !engine.intendsStop(ref) {
		engine.intents[ref] = stop
	}
}

func (engine *engine) intendsStop(ref graph2.Ref) bool {
	_, present := engine.intents[ref]
	return present
}

func (engine *engine) runningOrders() []graph2.Ref {
	refs := make([]graph2.Ref, 0, len(engine.active))
	for ref := range engine.active {
		refs = append(refs, ref)
	}
	slicesReverse(refs)
	return refs
}
