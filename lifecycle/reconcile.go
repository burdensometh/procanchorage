package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"syscall"
	"time"

	"procanchorage/graph"
	"procanchorage/health"
	"procanchorage/runtime"
	"procanchorage/socketset"
	"procanchorage/state"
)

func (engine *engine) step(ctx context.Context) error {
	engine.stats.Ticks++
	if len(engine.recovering) != 0 {
		next := engine.current.Clone()
		changed, err := engine.reconcilePrevious(&next)
		if err != nil {
			return err
		}
		if changed {
			next.PruneLeases()
			if err := engine.save(next); err != nil {
				return err
			}
		}
	}
	if err := engine.harvest(); err != nil {
		return err
	}
	if err := engine.expireGrace(ctx); err != nil {
		return err
	}
	if err := engine.probeDue(ctx); err != nil {
		return err
	}
	engine.cascade()
	if err := engine.dispatchStops(engine.now()); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	return engine.startNext(ctx)
}

func (engine *engine) startNext(ctx context.Context) error {
	if len(engine.intents) != 0 {
		return nil
	}
	// V1 runs one startup through its readiness barrier at a time.
	for _, running := range engine.active {
		record := engine.current.Instances[running.binding.Owner.Service]
		if record.Phase == state.Starting && !engine.intendsStop(record.Service) {
			return nil
		}
	}
	at := engine.now()
	for _, name := range engine.topology.Order() {
		if !engine.canStart(name, at) {
			continue
		}
		return engine.startChild(ctx, name, at)
	}
	return nil
}

func (engine *engine) canStart(name string, at time.Time) bool {
	if !engine.desired(name) || engine.active[name] != nil || engine.isRecovering(name) {
		return false
	}
	previous, found := engine.current.Instances[name]
	if found && (previous.Phase.Active() || previous.Phase == state.Halted ||
		(previous.RetryAt != nil && at.Before(*previous.RetryAt))) {
		return false
	}
	return len(engine.topology.Blockers(name, engine.isReady)) == 0
}

func (engine *engine) startChild(ctx context.Context, name string, at time.Time) error {
	spec, _ := engine.topology.Service(name)
	next := engine.current.Clone()
	if next.LastGeneration == ^uint64(0) || next.LastLease == ^uint64(0) {
		return errors.New("instance or listener counter is exhausted")
	}
	next.LastGeneration++
	previous := next.Instances[name]
	record := state.Instance{
		Service: name, Generation: next.LastGeneration, Revision: engine.topology.Revision(),
		StartedAt: at.UTC(), Phase: state.Starting, Failures: previous.Failures,
	}
	owner := socketset.Owner{Service: name, Generation: record.Generation, Lease: next.LastLease + 1}
	binding, err := engine.listeners.Acquire(ctx, spec.Listen, owner)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return engine.startFailed(next, record, spec, "listener", err)
	}
	descriptor, err := engine.listeners.Duplicate(owner)
	if err != nil {
		_ = engine.listeners.Release(owner)
		return engine.startFailed(next, record, spec, "duplicate-listener", err)
	}

	log := engine.logs.Allocate(name, record.Generation)
	process, err := engine.inspector.Start(runtime.Launch{
		Service: name, Generation: record.Generation, Address: binding.Address,
		Spec: spec, Listener: descriptor, Log: log,
	})
	_ = descriptor.Close()
	if err != nil {
		_ = engine.listeners.Release(owner)
		engine.pruneLogs()
		return engine.startFailed(next, record, spec, "start-process", err)
	}
	engine.stats.Spawned++
	identity := process.Identity()
	record.Identity, record.Lease = &identity, owner.Lease
	record.StartedAt = engine.now().UTC()
	next.AddLease(state.Lease{
		ID: owner.Lease, Service: name, Generation: record.Generation,
		Address: binding.Address, GrantedAt: at.UTC(),
	})
	next.Record("child-started", engine.now(), record)
	next.PruneLeases()
	if err := engine.save(next); err != nil {
		return errors.Join(err, process.Abort(), engine.listeners.Release(owner))
	}
	live := &child{
		process: process, binding: binding, spec: spec, schedule: health.NewSchedule(engine.now(), spec.Probe),
	}
	engine.active[name] = live
	engine.pruneLogs()
	if err := process.Commit(); err != nil {
		engine.wantStop(name, stopIntent{cause: "start-gate-failed", failure: true})
		return process.Signal(syscall.SIGKILL)
	}
	if err := engine.listeners.HandOff(owner); err != nil {
		return fmt.Errorf("hand off listener %d: %w", owner.Lease, err)
	}
	return nil
}

func (engine *engine) pruneLogs() {
	active := make(map[uint64]bool, len(engine.active))
	for _, child := range engine.active {
		active[child.binding.Owner.Generation] = true
	}
	engine.logs.Prune(active)
}

func (engine *engine) startFailed(next state.Snapshot, record state.Instance, spec graph.Service, operation string, cause error) error {
	record.Cause = operation + ": " + cause.Error()
	engine.setOutcome(&record, spec, true, engine.now())
	next.Record("child-start-failed", engine.now(), record)
	return engine.save(next)
}

func (engine *engine) harvest() error {
	for _, name := range engine.reverseLive() {
		live := engine.active[name]
		if exit, done := live.process.CurrentExit(); done {
			if err := engine.finish(name, live, exit); err != nil {
				return err
			}
		}
	}
	return nil
}

func (engine *engine) finish(name string, live *child, exit runtime.Exit) error {
	next := engine.current.Clone()
	record := next.Instances[name]
	at := engine.now()
	if err := next.RetireLease(record.Lease, record.Generation, at); err != nil {
		return err
	}
	record.ExitCode, record.Signal = exit.Code, exit.Signal
	intent, planned := engine.intents[name]
	switch {
	case planned && !intent.failure:
		record.Phase, record.Cause = state.Exited, intent.cause
		record.RetryAt, record.FinishedAt, record.Failures = nil, state.Time(at), 0
	case planned:
		record.Cause = intent.cause
		engine.setOutcome(&record, live.spec, true, at)
	default:
		record.Cause = explainExit(exit)
		engine.setOutcome(&record, live.spec, !exit.Succeeded(), at)
	}
	next.Record("child-exited", at, record)
	if !engine.topology.Has(name) {
		delete(next.Instances, name)
	}
	next.PruneLeases()
	if err := engine.listeners.Release(live.binding.Owner); err != nil {
		return err
	}
	delete(engine.active, name)
	delete(engine.intents, name)
	engine.pruneLogs()
	engine.stats.Reaped++
	return engine.save(next)
}

func explainExit(exit runtime.Exit) string {
	switch {
	case exit.Signal != "":
		return "signal: " + exit.Signal
	case exit.WaitError != "":
		return "wait: " + exit.WaitError
	case exit.Code != nil:
		return fmt.Sprintf("exit status %d", *exit.Code)
	default:
		return "child exited without an exit status"
	}
}

func (engine *engine) setOutcome(record *state.Instance, spec graph.Service, failed bool, at time.Time) {
	record.FinishedAt = state.Time(at)
	policy := spec.Restart
	if !engine.desired(record.Service) ||
		policy.Mode == "never" || (policy.Mode == "on-failure" && !failed) {
		record.Phase, record.RetryAt = state.Halted, nil
		return
	}
	if record.ReadyAt != nil && !at.Before(record.ReadyAt.Add(graph.Milliseconds(policy.StableMS))) {
		record.Failures = 0
	}
	record.Failures = min(record.Failures, 63) + 1
	delay := backoff(graph.Milliseconds(policy.BaseMS), graph.Milliseconds(policy.MaximumMS), record.Failures)
	record.Phase, record.RetryAt = state.Backoff, state.Time(at.Add(delay))
}

func (engine *engine) probeDue(ctx context.Context) error {
	// The current scheduler visits the existing topology each tick.
	for _, name := range engine.topology.Order() {
		live := engine.active[name]
		if live == nil || engine.intendsStop(name) {
			continue
		}
		engine.stats.ProbeVisits++
		at := engine.now()
		record := engine.current.Instances[name]
		if !live.schedule.Due(at, record.Phase == state.Starting) {
			continue
		}
		if err := engine.probeChild(ctx, live, record, at); err != nil {
			return err
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil
}

func (engine *engine) probeChild(ctx context.Context, live *child, record state.Instance, at time.Time) error {
	var result state.Health
	if problem := health.VerifyProcess(engine.inspector, *record.Identity, at.UTC()); problem != nil {
		result = *problem
	} else {
		engine.stats.Probes++
		result = engine.probe.Measure(ctx, health.Target{
			Address: live.binding.Address, Generation: record.Generation, Identity: *record.Identity, Spec: live.spec.Probe,
		})
		if problem := health.VerifyProcess(engine.inspector, *record.Identity, engine.now().UTC()); problem != nil {
			result = *problem
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	at = engine.now()
	result.At = at.UTC()
	live.schedule.Observed(at)
	kind := "health-sampled"
	record.Health = &result
	switch {
	case record.Phase == state.Starting && !at.Before(live.schedule.Deadline):
		engine.wantStop(record.Service, stopIntent{cause: "startup-timeout: " + result.Code, failure: true})
		record.Phase = state.Stopping
		record.Cause = engine.intents[record.Service].cause
		kind = "health-revoked"
	case result.Code == health.Ready && record.Phase == state.Starting:
		record.ReadyAt, record.Phase = state.Time(at), state.Ready
		kind = "child-ready"
	case result.Code == health.Ready:
		// A successful probe ends any open tolerance window without
		// restarting the process or disturbing its consumers.
		if live.healthGrace != nil {
			live.healthGrace = nil
			record.Phase, record.Cause = state.Ready, ""
			kind = "health-restored"
		}
	case record.Phase == state.Starting:
		// Startup failures keep the instance in its starting phase until the
		// startup deadline; tolerance windows only apply once ready.
	case engine.readyFailureDecision(live, &record, at) == graceTolerated:
		kind = "health-degraded"
	default:
		engine.wantStop(record.Service, stopIntent{cause: "health-lost: " + result.Code, failure: true})
		record.Phase = state.Stopping
		record.Cause = engine.intents[record.Service].cause
		kind = "health-revoked"
	}
	next := engine.current.Clone()
	next.Record(kind, at, record)
	return engine.save(next)
}

// graceDecision describes how a non-ready sample on a ready instance is handled.
type graceDecision int

const (
	graceTolerated graceDecision = iota
	graceRevoked
)

// readyFailureDecision applies a configured readiness tolerance window to a
// non-ready sample from an already ready instance.
func (engine *engine) readyFailureDecision(live *child, record *state.Instance, at time.Time) graceDecision {
	if record.Phase != state.Ready && record.Phase != state.Degraded {
		return graceRevoked
	}
	window := live.spec.Probe.ToleranceMS
	if window == 0 || !health.Tolerable(record.Health.Code) {
		live.healthGrace = nil
		return graceRevoked
	}
	if live.healthGrace == nil {
		live.healthGrace = &graceWindow{
			Since:    at.UTC(),
			Deadline: at.Add(graph.Milliseconds(window)),
			Code:     record.Health.Code,
		}
		record.Cause = "health-tolerating: " + record.Health.Code
	} else if !at.Before(live.healthGrace.Deadline) {
		// Persistent failure reached the window end: revoke readiness and
		// follow the normal stop flow. The restart clock is derived from the
		// real process exit in finish, not from this deadline.
		live.healthGrace = nil
		return graceRevoked
	}
	record.Phase = state.Degraded
	return graceTolerated
}

// expireGrace ends tolerance windows whose deadline has been reached without a
// successful sample, including when a probe was still in flight at the end tick.
func (engine *engine) expireGrace(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}
	for _, name := range engine.topology.Order() {
		live := engine.active[name]
		if live == nil || live.healthGrace == nil || engine.intendsStop(name) {
			continue
		}
		at := engine.now()
		if at.Before(live.healthGrace.Deadline) {
			continue
		}
		code := live.healthGrace.Code
		live.healthGrace = nil
		next := engine.current.Clone()
		record := next.Instances[name]
		engine.wantStop(name, stopIntent{cause: "health-lost: " + code, failure: true})
		record.Phase, record.Cause = state.Stopping, engine.intents[name].cause
		next.Record("health-revoked", at, record)
		if err := engine.save(next); err != nil {
			return err
		}
	}
	return nil
}

func (engine *engine) cascade() {
	// Use the specs actually held by live instances, including old specs
	// still running during an application of the next manifest.
	changed := true
	for changed {
		changed = false
		for _, name := range engine.reverseLive() {
			if engine.intendsStop(name) {
				continue
			}
			if !engine.desired(name) {
				engine.wantStop(name, stopIntent{cause: "no-longer-desired"})
				changed = true
				continue
			}
			for _, dependency := range engine.active[name].spec.After {
				if !engine.isReady(dependency) {
					engine.wantStop(name, stopIntent{cause: "dependency-unavailable: " + dependency})
					changed = true
					break
				}
			}
		}
	}
}

func (engine *engine) reverseLive() []string {
	return engine.runningOrders()
}

func (engine *engine) hasLiveConsumer(name string) bool {
	for _, live := range engine.active {
		if slices.Contains(live.spec.After, name) {
			return true
		}
	}
	return false
}

func (engine *engine) dispatchStops(at time.Time) error {
	for _, name := range engine.reverseLive() {
		intent, wanted := engine.intents[name]
		if !wanted {
			continue
		}
		live := engine.active[name]
		if live.deadline.IsZero() {
			if engine.hasLiveConsumer(name) {
				continue
			}
			if err := engine.sendTerm(name, live, intent, at); err != nil {
				return err
			}
		} else if !live.killed && !at.Before(live.deadline) {
			if err := engine.sendKill(name, live, at); err != nil {
				return err
			}
		}
	}
	return nil
}

func (engine *engine) sendTerm(name string, live *child, intent stopIntent, at time.Time) error {
	next := engine.current.Clone()
	record := next.Instances[name]
	record.Phase, record.Cause = state.Stopping, intent.cause
	next.Record("stop-requested", at, record)
	if err := engine.save(next); err != nil {
		return err
	}
	live.deadline = at.Add(graph.Milliseconds(live.spec.StopMS))
	return live.process.Signal(syscall.SIGTERM)
}

func (engine *engine) sendKill(name string, live *child, at time.Time) error {
	live.killed = true
	killErr := live.process.Signal(syscall.SIGKILL)
	if killErr != nil {
		return killErr
	}
	next := engine.current.Clone()
	next.Record("stop-escalated", at, next.Instances[name])
	return engine.save(next)
}

func (engine *engine) shutdown(failed bool) error {
	engine.stopping = true
	if failed {
		return engine.abortAll()
	}
	for _, name := range engine.reverseLive() {
		engine.wantStop(name, stopIntent{cause: "supervisor-shutdown"})
	}
	deadline := time.Now().Add(8 * time.Second)
	for len(engine.active) > 0 && time.Now().Before(deadline) {
		if err := engine.harvest(); err != nil {
			return errors.Join(err, engine.abortAll())
		}
		if err := engine.dispatchStops(engine.now()); err != nil {
			return errors.Join(err, engine.abortAll())
		}
		if len(engine.active) > 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if len(engine.active) > 0 {
		for _, name := range engine.reverseLive() {
			if err := engine.sendKill(name, engine.active[name], engine.now()); err != nil {
				return errors.Join(err, engine.abortAll())
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, name := range engine.reverseLive() {
			if _, err := engine.active[name].process.Wait(ctx); err != nil {
				return errors.Join(err, engine.abortAll())
			}
		}
		if err := engine.harvest(); err != nil {
			return err
		}
	}
	next := engine.current.Clone()
	next.Append(state.Receipt{
		At: engine.now(), Kind: "supervisor-closed", Revision: engine.topology.Revision(), Identity: next.Supervisor,
	})
	next.Supervisor = nil
	return engine.save(next)
}

func (engine *engine) abortAll() error {
	var joined error
	for _, name := range engine.reverseLive() {
		joined = errors.Join(joined, engine.active[name].process.Signal(syscall.SIGKILL))
	}
	for _, name := range engine.reverseLive() {
		live := engine.active[name]
		joined = errors.Join(joined, live.process.Abort(), engine.listeners.Release(live.binding.Owner))
	}
	clear(engine.intents)
	clear(engine.active)
	return joined
}
