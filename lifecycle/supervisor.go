package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"procanchorage/graph"
	"procanchorage/health"
	"procanchorage/runtime"
	"procanchorage/socketset"
	"procanchorage/state"
)

type Problem struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

func (problem *Problem) Error() string { return problem.Message }

func newProblem(kind, message string) *Problem { return &Problem{kind, message} }

var ErrUnavailable = newProblem("unavailable", "supervisor has stopped")

type Journal interface {
	Snapshot() state.Snapshot
	Save(state.Snapshot) error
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
	process  *runtime.Child
	binding  socketset.Binding
	spec     graph.Service
	schedule health.Schedule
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
	current    state.Snapshot
	topology   *graph.Topology
	inspector  runtime.Inspector
	probe      *health.Probe
	listeners  *socketset.Registry
	logs       *runtime.Logs
	active     map[string]*child
	intents    map[string]stopIntent
	recovering map[string]socketset.Owner
	stats      Stats
	stopping   bool
}

func Start(ctx context.Context, journal Journal, initial *graph.Manifest, options Options) (*Supervisor, error) {
	options.Limits = options.Limits.withDefaults()
	if options.Limits.Tick < 5*time.Millisecond || options.Limits.Tick > time.Second {
		return nil, errors.New("tick must be between 5ms and 1s")
	}
	if options.Clock == nil {
		options.Clock = wallClock{}
	}
	inspector, err := runtime.LinuxInspector()
	if err != nil {
		return nil, err
	}
	engine := &engine{
		journal: journal, clock: options.Clock, limits: options.Limits,
		inspector: inspector, probe: health.New(), listeners: socketset.New(), logs: runtime.NewLogs(),
		active: make(map[string]*child), intents: make(map[string]stopIntent), recovering: make(map[string]socketset.Owner),
		current: journal.Snapshot(),
	}
	if err := engine.bootstrap(ctx, initial); err != nil {
		_ = engine.listeners.Close()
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

func (engine *engine) bootstrap(ctx context.Context, initial *graph.Manifest) error {
	next := engine.current.Clone()
	owner, err := engine.inspector.Read(os.Getpid())
	if err != nil {
		return fmt.Errorf("identify supervisor: %w", err)
	}
	if next.Supervisor != nil {
		live, err := engine.inspector.Matches(*next.Supervisor)
		if err != nil || live {
			return errors.New("previous supervisor identity is still active or cannot be verified")
		}
	}
	next.Supervisor = &owner.Identity
	if next.Manifest != nil {
		engine.topology, err = graph.Build(*next.Manifest)
		if err != nil {
			return fmt.Errorf("load v1 topology: %w", err)
		}
	}
	if initial != nil {
		normalized, err := graph.Normalize(*initial)
		if err != nil {
			return err
		}
		if err := checkReservationManifest(next, normalized); err != nil {
			return err
		}
		topology, err := graph.Build(normalized)
		if err != nil {
			return err
		}
		plan, err := graph.Compare(engine.topology, topology)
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
	next.Append(state.Receipt{
		At: engine.now(), Kind: "supervisor-opened", Revision: engine.topology.Revision(), Identity: &owner.Identity,
	})
	mutated, err := engine.reconcilePrevious(&next)
	if err != nil {
		return err
	}
	if mutated {
		next.PruneLeases()
	}
	if err := engine.rebuildReservations(ctx, &next); err != nil {
		return err
	}
	return engine.save(next)
}

func (engine *engine) now() time.Time { return engine.clock.Now() }

type writeFailure struct{ cause error }

func (failure *writeFailure) Error() string { return "commit v1 state: " + failure.cause.Error() }
func (failure *writeFailure) Unwrap() error { return failure.cause }

func (engine *engine) save(next state.Snapshot) error {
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

func (supervisor *Supervisor) Snapshot(ctx context.Context) (state.Snapshot, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state.Snapshot, error) { return engine.current.Clone(), nil })
}

func (supervisor *Supervisor) History(ctx context.Context, query state.HistoryQuery) (state.HistoryPage, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state.HistoryPage, error) {
		return engine.current.History(query), nil
	})
}

func (supervisor *Supervisor) Listeners(ctx context.Context, query state.ListenerQuery) (state.ListenerPage, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state.ListenerPage, error) {
		return engine.current.Listeners(query), nil
	})
}

func (supervisor *Supervisor) Owner(ctx context.Context, address string) (state.Lease, error) {
	return invoke(ctx, supervisor, func(engine *engine) (state.Lease, error) {
		lease, found := engine.current.CurrentOwner(address)
		if !found {
			return state.Lease{}, newProblem("not-found", "endpoint has no current listener owner")
		}
		return lease, nil
	})
}

func (supervisor *Supervisor) Topology(ctx context.Context) (TopologyView, error) {
	return invoke(ctx, supervisor, func(engine *engine) (TopologyView, error) { return engine.topologyView(), nil })
}

func (supervisor *Supervisor) Process(ctx context.Context, name string) (runtime.Observation, error) {
	return invoke(ctx, supervisor, func(engine *engine) (runtime.Observation, error) { return engine.observe(name) })
}

func (supervisor *Supervisor) Logs(ctx context.Context, name string, generation, after uint64) (runtime.LogPage, error) {
	return invoke(ctx, supervisor, func(engine *engine) (runtime.LogPage, error) {
		page, err := engine.logs.Page(name, generation, after)
		if errors.Is(err, runtime.ErrNoLog) {
			err = newProblem("not-found", err.Error())
		}
		return page, err
	})
}

func (supervisor *Supervisor) Plan(ctx context.Context, manifest graph.Manifest) (graph.Plan, error) {
	return invoke(ctx, supervisor, func(engine *engine) (graph.Plan, error) {
		_, _, plan, err := engine.plan(manifest)
		return plan, err
	})
}

func (supervisor *Supervisor) Apply(ctx context.Context, manifest graph.Manifest) (graph.Plan, error) {
	return invoke(ctx, supervisor, func(engine *engine) (graph.Plan, error) { return engine.apply(manifest) })
}

type OperatorResult struct {
	Service     string             `json:"service"`
	Paused      bool               `json:"paused"`
	Changed     bool               `json:"changed"`
	Affected    []string           `json:"affected,omitempty"`
	LastReceipt uint64             `json:"last_receipt"`
	Reservation *state.Reservation `json:"reservation,omitempty"`
}

// PauseOptions controls an operator pause. KeepPort establishes a durable
// reservation of the service's fixed loopback endpoint for the duration of
// the pause; services without a fixed port or without the option behave as
// before and release their listener when stopped.
type PauseOptions struct {
	KeepPort bool
}

func (supervisor *Supervisor) Pause(ctx context.Context, name string) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) {
		return engine.pause(name, true, false)
	})
}

func (supervisor *Supervisor) PauseWithOptions(ctx context.Context, name string, options PauseOptions) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) {
		return engine.pause(name, true, options.KeepPort)
	})
}

// PauseWithReservation pauses name and keeps its fixed loopback port reserved.
func (supervisor *Supervisor) PauseWithReservation(ctx context.Context, name string) (OperatorResult, error) {
	return supervisor.PauseWithOptions(ctx, name, PauseOptions{KeepPort: true})
}

func (supervisor *Supervisor) Resume(ctx context.Context, name string) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) {
		return engine.pause(name, false, false)
	})
}

// ReleaseReservation ends the port reservation for name while leaving the
// service paused. The endpoint becomes available to other services once the
// held socket is closed.
func (supervisor *Supervisor) ReleaseReservation(ctx context.Context, name string) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) {
		return engine.releaseReservation(name)
	})
}

// ReleaseReservationByID releases the reservation with the given durable ID.
func (supervisor *Supervisor) ReleaseReservationByID(ctx context.Context, id uint64) (OperatorResult, error) {
	return invoke(ctx, supervisor, func(engine *engine) (OperatorResult, error) {
		reservation, found := engine.current.Reservation(id)
		if !found {
			return OperatorResult{}, newProblem("not-found", fmt.Sprintf("reservation %d is absent", id))
		}
		return engine.releaseReservation(reservation.Service)
	})
}

// Reservations returns the current durable port reservations.
func (supervisor *Supervisor) Reservations(ctx context.Context) ([]state.Reservation, error) {
	return invoke(ctx, supervisor, func(engine *engine) ([]state.Reservation, error) {
		return engine.reservations(), nil
	})
}

func (engine *engine) plan(input graph.Manifest) (graph.Manifest, *graph.Topology, graph.Plan, error) {
	normalized, err := graph.Normalize(input)
	if err != nil {
		return graph.Manifest{}, nil, graph.Plan{}, newProblem("invalid-manifest", err.Error())
	}
	topology, err := graph.Build(normalized)
	if err != nil {
		return graph.Manifest{}, nil, graph.Plan{}, newProblem("invalid-topology", err.Error())
	}
	plan, err := graph.Compare(engine.topology, topology)
	if err != nil {
		return graph.Manifest{}, nil, graph.Plan{}, newProblem("revision-conflict", err.Error())
	}
	if err := checkReservationManifest(engine.current, normalized); err != nil {
		return graph.Manifest{}, nil, graph.Plan{}, err
	}
	return normalized, topology, plan, nil
}

func (engine *engine) recordManifest(next *state.Snapshot, plan graph.Plan) {
	next.Append(state.Receipt{
		At: engine.now(), Kind: "manifest-applied", Revision: plan.To,
		Cause: fmt.Sprintf("%d added, %d changed, %d removed", len(plan.Add), len(plan.Changed), len(plan.Remove)),
	})
	for _, name := range plan.Release {
		instance, exists := next.Instances[name]
		if exists && !instance.Phase.Active() {
			engine.makeEligible(next, instance)
		}
	}
}

func (engine *engine) apply(input graph.Manifest) (graph.Plan, error) {
	manifest, topology, plan, err := engine.plan(input)
	if err != nil || plan.From == plan.To {
		return plan, err
	}
	next := engine.current.Clone()
	next.SetManifest(manifest)
	engine.recordManifest(&next, plan)
	for _, name := range plan.Remove {
		if instance, exists := next.Instances[name]; exists && !instance.Phase.Active() {
			delete(next.Instances, name)
		}
	}
	if err := engine.save(next); err != nil {
		return graph.Plan{}, err
	}
	engine.topology = topology
	for _, name := range plan.Stop {
		engine.wantStop(name, stopIntent{cause: "manifest-changed"})
	}
	return plan, nil
}

func (engine *engine) pause(name string, paused bool, keepPort bool) (OperatorResult, error) {
	result := OperatorResult{Service: name, Paused: paused, LastReceipt: engine.current.LastSequence}
	if !engine.topology.Has(name) {
		return result, newProblem("not-found", "service is absent from the active manifest")
	}
	spec, _ := engine.topology.Service(name)
	keep, err := reservationKeepRequested(spec, keepPort)
	if err != nil {
		return result, err
	}
	next := engine.current.Clone()
	current := next.Paused[name]
	instance, known := next.Instances[name]
	reset := !paused && known && (instance.Phase == state.Halted || instance.Phase == state.Backoff)
	if current == paused && !reset {
		// Repeated pause is idempotent, but an explicit retention request can
		// upgrade an existing pause that was taken without a reservation.
		if paused && keep {
			if existing, ok := next.ReservationByService(name); !ok {
				reservation, addErr := engine.addReservationIntent(&next, name, "operator-paused")
				if addErr != nil {
					return result, addErr
				}
				if saveErr := engine.save(next); saveErr != nil {
					return result, saveErr
				}
				result.Changed, result.LastReceipt = true, next.LastSequence
				result.Reservation = reservation
			} else {
				result.Reservation = &existing
			}
		}
		return result, nil
	}
	event := "operator-resumed"
	var reservation *state.Reservation
	if paused {
		next.Paused[name] = true
		event = "operator-paused"
		if keep {
			reservation, err = engine.addReservationIntent(&next, name, "operator-paused")
			if err != nil {
				return result, err
			}
		}
	} else {
		delete(next.Paused, name)
		if reset {
			engine.makeEligible(&next, instance)
		}
	}
	next.Append(state.Receipt{Kind: event, At: engine.now(), Service: name, Revision: engine.topology.Revision()})
	if err := engine.save(next); err != nil {
		return result, err
	}
	result.Changed, result.LastReceipt = true, next.LastSequence
	result.Reservation = reservation
	if paused {
		closure := engine.topology.DependentsClosure([]string{name})
		for _, affected := range engine.topology.ReverseOrder() {
			if closure[affected] {
				result.Affected = append(result.Affected, affected)
				engine.wantStop(affected, stopIntent{cause: event})
			}
		}
	} else {
		result.Affected = []string{name}
	}
	return result, nil
}

func (engine *engine) makeEligible(snapshot *state.Snapshot, instance state.Instance) {
	instance.Phase, instance.RetryAt, instance.Failures = state.Exited, nil, 0
	snapshot.Record("eligible", engine.now(), instance)
}

func (engine *engine) desired(name string) bool {
	service, found := engine.topology.Service(name)
	return found && !service.Disabled && !engine.current.Paused[name]
}

func (engine *engine) isReady(name string) bool {
	active := engine.active[name]
	if active == nil || engine.intendsStop(name) || engine.current.Instances[name].Phase != state.Ready {
		return false
	}
	_, exited := active.process.CurrentExit()
	return !exited
}

func (engine *engine) wantStop(name string, stop stopIntent) {
	if engine.active[name] != nil && !engine.intendsStop(name) {
		engine.intents[name] = stop
	}
}

func (engine *engine) intendsStop(name string) bool {
	_, present := engine.intents[name]
	return present
}

func (engine *engine) runningOrders() []string {
	names := graph.Names(engine.active)
	slices.Reverse(names)
	return names
}
