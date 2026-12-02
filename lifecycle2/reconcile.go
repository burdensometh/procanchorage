package lifecycle2

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	"procanchorage/graph2"
	"procanchorage/health2"
	"procanchorage/runtime2"
	"procanchorage/socketset2"
	"procanchorage/state2"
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
	for _, running := range engine.active {
		record := engine.current.Instances[running.binding.Owner.Service]
		if record.Phase == state2.Starting && !engine.intendsStop(record.Service.Ref()) {
			return nil
		}
	}
	at := engine.now()
	for _, ref := range engine.topology.Order() {
		if !engine.canStart(ref, at) {
			continue
		}
		return engine.startChild(ctx, ref, at)
	}
	return nil
}

func (engine *engine) canStart(ref graph2.Ref, at time.Time) bool {
	if !engine.desired(ref) || engine.active[ref] != nil || engine.isRecovering(ref) {
		return false
	}
	previous, found := engine.current.Instances[ref]
	if found && (previous.Phase.Active() || previous.Phase == state2.Halted ||
		(previous.RetryAt != nil && at.Before(*previous.RetryAt))) {
		return false
	}
	return len(engine.topology.Blockers(ref, engine.isReady)) == 0
}

func (engine *engine) startChild(ctx context.Context, ref graph2.Ref, at time.Time) error {
	spec, _ := engine.topology.Service(ref)
	next := engine.current.Clone()
	if next.LastGeneration == ^uint64(0) || next.LastLease == ^uint64(0) {
		return errors.New("instance or listener counter is exhausted")
	}
	next.LastGeneration++
	previous := next.Instances[ref]
	record := state2.Instance{
		Service: state2.AsRef(ref), Generation: next.LastGeneration, Revision: engine.topology.Revision(),
		StartedAt: at.UTC(), Phase: state2.Starting, Failures: previous.Failures,
	}
	owner := socketset2.Owner{Service: ref, Generation: record.Generation, Lease: next.LastLease + 1}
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

	log := engine.logs.Allocate(ref, record.Generation)
	process, err := engine.inspector.Start(runtime2.Launch{
		Service: ref, Generation: record.Generation, Address: binding.Address,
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
	record.Identity, record.Lease = toV2Identity(&identity), owner.Lease
	record.StartedAt = engine.now().UTC()
	next.AddLease(state2.Lease{
		ID: owner.Lease, Service: state2.AsRef(ref), Generation: record.Generation,
		Address: binding.Address, GrantedAt: at.UTC(),
	})
	next.Record("child-started", engine.now(), record)
	next.PruneLeases()
	if err := engine.save(next); err != nil {
		return errors.Join(err, process.Abort(), engine.listeners.Release(owner))
	}
	live := &child{
		process: process, binding: binding, spec: spec, schedule: health2.NewSchedule(engine.now(), spec.Probe),
	}
	engine.active[ref] = live
	engine.pruneLogs()
	if err := process.Commit(); err != nil {
		engine.wantStop(ref, stopIntent{cause: "start-gate-failed", failure: true})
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

func (engine *engine) startFailed(next state2.Snapshot, record state2.Instance, spec graph2.Service, operation string, cause error) error {
	record.Cause = operation + ": " + cause.Error()
	engine.setOutcome(&record, spec, true, engine.now())
	next.Record("child-start-failed", engine.now(), record)
	return engine.save(next)
}

func (engine *engine) harvest() error {
	for _, ref := range engine.reverseLive() {
		live := engine.active[ref]
		if exit, done := live.process.CurrentExit(); done {
			if err := engine.finish(ref, live, exit); err != nil {
				return err
			}
		}
	}
	return nil
}

func (engine *engine) finish(ref graph2.Ref, live *child, exit runtime2.Exit) error {
	next := engine.current.Clone()
	record := next.Instances[ref]
	at := engine.now()
	if err := next.RetireLease(record.Lease, record.Generation, at); err != nil {
		return err
	}
	record.ExitCode, record.Signal = exit.Code, exit.Signal
	intent, planned := engine.intents[ref]
	switch {
	case planned && !intent.failure:
		record.Phase, record.Cause = state2.Exited, intent.cause
		record.RetryAt, record.FinishedAt, record.Failures = nil, state2.Time(at), 0
	case planned:
		record.Cause = intent.cause
		engine.setOutcome(&record, live.spec, true, at)
	default:
		record.Cause = explainExit(exit)
		engine.setOutcome(&record, live.spec, !exit.Succeeded(), at)
	}
	next.Record("child-exited", at, record)
	if !engine.topology.Has(ref) {
		delete(next.Instances, ref)
	}
	next.PruneLeases()
	if err := engine.listeners.Release(live.binding.Owner); err != nil {
		return err
	}
	delete(engine.active, ref)
	delete(engine.intents, ref)
	engine.pruneLogs()
	engine.stats.Reaped++
	return engine.save(next)
}

func explainExit(exit runtime2.Exit) string {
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

func (engine *engine) setOutcome(record *state2.Instance, spec graph2.Service, failed bool, at time.Time) {
	record.FinishedAt = state2.Time(at)
	policy := spec.Restart
	if !engine.desired(record.Service.Ref()) ||
		policy.Mode == "never" || (policy.Mode == "on-failure" && !failed) {
		record.Phase, record.RetryAt = state2.Halted, nil
		return
	}
	if record.ReadyAt != nil && !at.Before(record.ReadyAt.Add(graph2.Milliseconds(policy.StableMS))) {
		record.Failures = 0
	}
	record.Failures = min(record.Failures, 63) + 1
	delay := backoff(graph2.Milliseconds(policy.BaseMS), graph2.Milliseconds(policy.MaximumMS), record.Failures)
	record.Phase, record.RetryAt = state2.Backoff, state2.Time(at.Add(delay))
}

func (engine *engine) probeDue(ctx context.Context) error {
	for _, ref := range engine.topology.Order() {
		live := engine.active[ref]
		if live == nil || engine.intendsStop(ref) {
			continue
		}
		engine.stats.ProbeVisits++
		at := engine.now()
		record := engine.current.Instances[ref]
		if !live.schedule.Due(at, record.Phase == state2.Starting) {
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

func (engine *engine) probeChild(ctx context.Context, live *child, record state2.Instance, at time.Time) error {
	var result state2.Health
	if problem := health2.VerifyProcess(engine.inspector, *record.Identity, at.UTC()); problem != nil {
		result = *problem
	} else {
		engine.stats.Probes++
		result = engine.probe.Measure(ctx, health2.Target{
			Address: live.binding.Address, Generation: record.Generation, Identity: *record.Identity, Spec: live.spec.Probe,
		})
		if problem := health2.VerifyProcess(engine.inspector, *record.Identity, engine.now().UTC()); problem != nil {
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
	case record.Phase == state2.Starting && !at.Before(live.schedule.Deadline):
		engine.wantStop(record.Service.Ref(), stopIntent{cause: "startup-timeout: " + result.Code, failure: true})
		record.Phase = state2.Stopping
		record.Cause = engine.intents[record.Service.Ref()].cause
		kind = "health-revoked"
	case result.Code == health2.Ready && record.Phase == state2.Starting:
		record.ReadyAt, record.Phase = state2.Time(at), state2.Ready
		kind = "child-ready"
	case result.Code != health2.Ready && record.Phase == state2.Ready:
		engine.wantStop(record.Service.Ref(), stopIntent{cause: "health-lost: " + result.Code, failure: true})
		record.Phase = state2.Stopping
		record.Cause = engine.intents[record.Service.Ref()].cause
		kind = "health-revoked"
	}
	next := engine.current.Clone()
	next.Record(kind, at, record)
	return engine.save(next)
}

func (engine *engine) cascade() {
	changed := true
	for changed {
		changed = false
		for _, ref := range engine.reverseLive() {
			if engine.intendsStop(ref) {
				continue
			}
			if !engine.desired(ref) {
				engine.wantStop(ref, stopIntent{cause: "no-longer-desired"})
				changed = true
				continue
			}
			for _, dependency := range engine.active[ref].spec.After {
				depRef, err := graph2.In(dependency, ref.Domain)
				if err != nil || !engine.isReady(depRef) {
					engine.wantStop(ref, stopIntent{cause: "dependency-unavailable: " + dependency})
					changed = true
					break
				}
			}
		}
	}
}

func (engine *engine) reverseLive() []graph2.Ref { return engine.runningOrders() }

func (engine *engine) hasLiveConsumer(ref graph2.Ref) bool {
	for _, live := range engine.active {
		for _, dependency := range live.spec.After {
			if dep, err := graph2.In(dependency, live.binding.Owner.Service.Domain); err == nil && dep == ref {
				return true
			}
		}
	}
	return false
}

func (engine *engine) dispatchStops(at time.Time) error {
	for _, ref := range engine.reverseLive() {
		intent, wanted := engine.intents[ref]
		if !wanted {
			continue
		}
		live := engine.active[ref]
		if live.deadline.IsZero() {
			if engine.hasLiveConsumer(ref) {
				continue
			}
			if err := engine.sendTerm(ref, live, intent, at); err != nil {
				return err
			}
		} else if !live.killed && !at.Before(live.deadline) {
			if err := engine.sendKill(ref, live, at); err != nil {
				return err
			}
		}
	}
	return nil
}

func (engine *engine) sendTerm(ref graph2.Ref, live *child, intent stopIntent, at time.Time) error {
	next := engine.current.Clone()
	record := next.Instances[ref]
	record.Phase, record.Cause = state2.Stopping, intent.cause
	next.Record("stop-requested", at, record)
	if err := engine.save(next); err != nil {
		return err
	}
	live.deadline = at.Add(graph2.Milliseconds(live.spec.StopMS))
	return live.process.Signal(syscall.SIGTERM)
}

func (engine *engine) sendKill(ref graph2.Ref, live *child, at time.Time) error {
	live.killed = true
	killErr := live.process.Signal(syscall.SIGKILL)
	if killErr != nil {
		return killErr
	}
	next := engine.current.Clone()
	next.Record("stop-escalated", at, next.Instances[ref])
	return engine.save(next)
}

func (engine *engine) shutdown(failed bool) error {
	engine.stopping = true
	if failed {
		return engine.abortAll()
	}
	for _, ref := range engine.reverseLive() {
		engine.wantStop(ref, stopIntent{cause: "supervisor-shutdown"})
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
		for _, ref := range engine.reverseLive() {
			if err := engine.sendKill(ref, engine.active[ref], engine.now()); err != nil {
				return errors.Join(err, engine.abortAll())
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, ref := range engine.reverseLive() {
			if _, err := engine.active[ref].process.Wait(ctx); err != nil {
				return errors.Join(err, engine.abortAll())
			}
		}
		if err := engine.harvest(); err != nil {
			return err
		}
	}
	next := engine.current.Clone()
	next.Append(state2.Receipt{
		At: engine.now(), Kind: "supervisor-closed", Revision: engine.topology.Revision(), Identity: next.Supervisor,
	})
	next.Supervisor = nil
	return engine.save(next)
}

func (engine *engine) abortAll() error {
	var joined error
	for _, ref := range engine.reverseLive() {
		joined = errors.Join(joined, engine.active[ref].process.Signal(syscall.SIGKILL))
	}
	for _, ref := range engine.reverseLive() {
		live := engine.active[ref]
		joined = errors.Join(joined, live.process.Abort(), engine.listeners.Release(live.binding.Owner))
	}
	clear(engine.intents)
	clear(engine.active)
	return joined
}
