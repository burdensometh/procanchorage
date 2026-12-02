package lifecycle

import (
	"time"

	"procanchorage/graph"
	"procanchorage/state"
)

// budgeted reports whether the service restricts automatic restarts with a
// rolling budget.
func budgeted(spec graph.Service) bool { return spec.Restart.Budget != nil }

// syncLedgers aligns durable restart ledgers with a freshly committed manifest
// revision. Services that lose their budget keep no ledger; services that keep
// or gain one retain every charge already deducted, so reopen and revision
// changes always continue from the same consumed quota.
func (engine *engine) syncLedgers(next *state.Snapshot) {
	if next.Ledgers == nil {
		next.Ledgers = make(map[string]state.RestartLedger)
	}
	for name, service := range next.Manifest.Services {
		budget := service.Restart.Budget
		if budget == nil {
			delete(next.Ledgers, name)
			continue
		}
		ledger, exists := next.Ledgers[name]
		if !exists {
			ledger = state.RestartLedger{Limit: budget.Limit, WindowMS: budget.WindowMS, Charges: []state.RestartCharge{}}
		} else {
			ledger.Limit, ledger.WindowMS = budget.Limit, budget.WindowMS
		}
		next.Ledgers[name] = ledger
	}
	for name := range next.Ledgers {
		if _, exists := next.Manifest.Services[name]; !exists {
			delete(next.Ledgers, name)
		}
	}
}

// admitRestart applies the rolling restart budget to an abnormal exit that is
// otherwise eligible for an automatic restart. When a budget is configured it
// deducts one durable charge (idempotent per generation) and either admits the
// restart or suppresses it until the oldest charge ages out. The returned
// retryAt is the earliest time the next instance may start; the boolean reports
// whether the restart was suppressed by the budget. Receipts are appended to
// next so the deduction and any suppression commit atomically with the exit.
func (engine *engine) admitRestart(next *state.Snapshot, record *state.Instance, spec graph.Service, at time.Time, backoffUntil time.Time) (retryAt time.Time, suppressed bool) {
	budget := spec.Restart.Budget
	if budget == nil {
		return backoffUntil, false
	}
	ledger, exists := next.Ledgers[record.Service]
	if !exists {
		ledger = state.RestartLedger{Limit: budget.Limit, WindowMS: budget.WindowMS, Charges: []state.RestartCharge{}}
	}
	// Charging first means the restart that replaces this generation is itself
	// counted inside the window. Charge is idempotent per generation, so a
	// reprocessed exit (for example after a supervisor crash) never deducts
	// twice.
	ledger.Charge(record.Generation, at)
	available, releaseAt := ledger.Available(at)
	next.Ledgers[record.Service] = ledger
	next.Append(state.Receipt{
		At: at.UTC(), Kind: "restart-charged", Service: record.Service,
		Generation: record.Generation, Revision: record.Revision, RetryAt: state.Time(releaseAt),
	})
	retryAt = backoffUntil
	if !available {
		if releaseAt.After(retryAt) {
			retryAt = releaseAt
		}
		record.Cause = "restart-budget-exhausted: retry held until rolling window frees a slot"
		next.Append(state.Receipt{
			At: at.UTC(), Kind: "restart-suppressed", Service: record.Service,
			Generation: record.Generation, Revision: record.Revision,
			Phase: state.Backoff, Cause: record.Cause, RetryAt: state.Time(retryAt),
		})
		return retryAt, true
	}
	return retryAt, false
}

// budgetView renders the durable budget state for status output.
func (engine *engine) budgetView(name string, spec graph.Service, instance state.Instance, hasInstance bool) *RestartBudgetView {
	at := engine.now()
	budget := spec.Restart.Budget
	view := &RestartBudgetView{Limit: budget.Limit, WindowMS: budget.WindowMS}
	ledger, exists := engine.current.Ledgers[name]
	if !exists {
		view.Available = budget.Limit
		return view
	}
	available, releaseAt := ledger.Available(at)
	view.Used = ledger.Used(at)
	view.Available = max(budget.Limit-view.Used, 0)
	if !available {
		view.EarliestRelease = state.Time(releaseAt.UTC())
	}
	// Suppression means the budget itself is holding the service: the instance
	// is parked in backoff and no restart slot is open right now.
	if hasInstance && instance.Phase == state.Backoff && !available {
		view.Suppressed = true
		view.SuppressedCause = instance.Cause
	}
	return view
}

// rearmBudgetOnResume re-applies a still-exhausted budget when an operator
// resumes a service that was parked in backoff or halted. It reports whether
// the service must remain suppressed; a free slot lets the normal resume path
// make the service eligible instead.
func (engine *engine) rearmBudgetOnResume(next *state.Snapshot, name string) bool {
	spec, found := engine.topology.Service(name)
	if !found || !budgeted(spec) {
		return false
	}
	ledger, exists := next.Ledgers[name]
	if !exists {
		return false
	}
	at := engine.now()
	available, releaseAt := ledger.Available(at)
	if available {
		return false
	}
	record := next.Instances[name]
	cause := "restart-budget-exhausted: retry held until rolling window frees a slot"
	record.Phase, record.Cause, record.RetryAt = state.Backoff, cause, state.Time(releaseAt)
	next.Instances[name] = record
	next.Append(state.Receipt{
		At: at.UTC(), Kind: "restart-suppressed", Service: name,
		Generation: record.Generation, Revision: record.Revision,
		Phase: state.Backoff, Cause: cause, RetryAt: state.Time(releaseAt),
	})
	return true
}

// gateBudget inspects a service whose backoff retry time has been reached. If
// its rolling budget still has no free slot (the release time can move when a
// later abnormal exit fills the window), the suppression is rearmed and
// persisted. It reports whether the service must keep waiting.
func (engine *engine) gateBudget(next *state.Snapshot, name string, at time.Time) bool {
	spec, found := engine.topology.Service(name)
	if !found || !budgeted(spec) {
		return false
	}
	ledger, exists := next.Ledgers[name]
	if !exists {
		return false
	}
	available, releaseAt := ledger.Available(at)
	if available {
		return false
	}
	record := next.Instances[name]
	retryAt := releaseAt
	cause := "restart-budget-exhausted: retry held until rolling window frees a slot"
	record.Phase, record.Cause, record.RetryAt = state.Backoff, cause, state.Time(retryAt)
	next.Instances[name] = record
	next.Append(state.Receipt{
		At: at.UTC(), Kind: "restart-suppressed", Service: name,
		Generation: record.Generation, Revision: record.Revision,
		Phase: state.Backoff, Cause: cause, RetryAt: state.Time(retryAt),
	})
	return true
}
