package lifecycle

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/state"
)

var fixtureBinary string

func TestMain(m *testing.M) {
	// The controlled child re-executes this test binary with
	// CONTROLLED_TEST_CHILD=true. Skip fixture setup in that mode so the child
	// runs exactly as it does without these tests present.
	if os.Getenv("CONTROLLED_TEST_CHILD") == "true" {
		os.Exit(m.Run())
	}
	_, thisFile, _, _ := runtime.Caller(0)
	moduleRoot := filepath.Dir(filepath.Dir(thisFile))
	dir, err := os.MkdirTemp("", "procanchorage-fixture-*")
	if err != nil {
		panic(err)
	}
	binary := filepath.Join(dir, "fixture")
	cmd := exec.Command("go", "build", "-C", moduleRoot, "-o", binary, "./examples/fixture")
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		panic(err)
	}
	fixtureBinary = binary
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// budgetManifest builds a single-service manifest whose fixture can be driven
// into controlled exits. Budget parameters are deliberately short so the
// rolling window can be observed inside one test.
func budgetManifest(mode string, limit, windowMS int, exitFile, cleanExitFile string) graph.Manifest {
	service := graph.Service{
		Command: []string{fixtureBinary, "--exit-file", exitFile, "--clean-exit-file", cleanExitFile},
		Probe:   graph.Probe{EveryMS: 25, TimeoutMS: 80, StartupMS: 2000},
		Restart: graph.Restart{
			Mode: mode, BaseMS: 30, MaximumMS: 60,
			Budget: &graph.RestartBudget{Limit: limit, WindowMS: windowMS},
		},
	}
	return graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{"svc": service}}
}

func serviceView(view View, name string) ServiceView {
	for _, candidate := range view.Services {
		if candidate.Name == name {
			return candidate
		}
	}
	return ServiceView{}
}

func awaitBudget(t *testing.T, super *Supervisor, predicate func(ServiceView) bool) ServiceView {
	t.Helper()
	view := awaitView(t, super, func(view View) bool {
		return predicate(serviceView(view, "svc"))
	})
	return serviceView(view, "svc")
}

// awaitReady waits until the named generation is serving, so a subsequent exit
// request can only be observed by that generation.
func awaitReady(t *testing.T, super *Supervisor, generation uint64) {
	t.Helper()
	awaitBudget(t, super, func(view ServiceView) bool {
		return view.Phase == "ready" && view.Instance != nil && view.Instance.Generation == generation
	})
}

// triggerExit posts a controlled-exit request and waits until the live fixture
// has consumed (removed) it. Because the fixture removes the file in the same
// step that makes it exit, this guarantees one request maps to exactly one
// process exit even across rapid restarts.
func triggerExit(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("go\n"), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("exit request at %s was never consumed", path)
}

// awaitInactive waits until the named generation is no longer an active
// process (the view reports "paused" for a parked, non-desired service even
// though the persisted instance phase is "exited").
func awaitInactive(t *testing.T, super *Supervisor, generation uint64) {
	t.Helper()
	awaitBudget(t, super, func(view ServiceView) bool {
		return view.Instance != nil && view.Instance.Generation == generation && !view.Instance.Phase.Active()
	})
}

// awaitBackoff waits until the named generation has exited into backoff.
func awaitBackoff(t *testing.T, super *Supervisor, generation uint64) {
	t.Helper()
	awaitBudget(t, super, func(view ServiceView) bool {
		return view.Instance != nil && view.Instance.Generation == generation && view.Phase == "backoff"
	})
}

func countReceipts(snapshot state.Snapshot, kind string) int {
	total := 0
	for _, receipt := range snapshot.Receipts {
		if receipt.Kind == kind {
			total++
		}
	}
	return total
}

func TestRestartBudgetChargesSuppressesAndReleases(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, "state")
	exitFile := filepath.Join(work, "exit")
	cleanFile := filepath.Join(work, "clean")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := budgetManifest("on-failure", 2, 1200, exitFile, cleanFile)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()

	awaitReady(t, super, 1)

	// First abnormal exit: one charge, replacement still starts because the
	// budget has a second free slot.
	triggerExit(t, exitFile)
	awaitBackoff(t, super, 1)
	awaitReady(t, super, 2)

	// Second abnormal exit fills the window; the replacement is suppressed.
	triggerExit(t, exitFile)
	suppressed := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Budget != nil && view.Budget.Suppressed
	})
	if suppressed.Instance.Generation != 2 {
		t.Fatalf("suppression must attach to the generation that exhausted the budget, got %d",
			suppressed.Instance.Generation)
	}
	if suppressed.Budget.Available != 0 || suppressed.Budget.EarliestRelease == nil {
		t.Fatalf("exhausted budget must show no slots and an earliest release: %+v", suppressed.Budget)
	}
	if suppressed.Phase != "backoff" || suppressed.Instance.RetryAt == nil {
		t.Fatalf("suppressed service must stay in backoff with a retry time: %+v", suppressed)
	}
	if suppressed.Cause == "" {
		t.Fatal("suppression must record a human-readable reason")
	}

	// The deduction and suppression are durable before any release.
	disk, err := state.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	ledger, exists := disk.Ledgers["svc"]
	if !exists || len(ledger.Charges) != 2 {
		t.Fatalf("durable ledger should hold two charges: %+v exists=%t", ledger, exists)
	}
	if countReceipts(disk, "restart-charged") != 2 || countReceipts(disk, "restart-suppressed") == 0 {
		t.Fatalf("missing budget receipts: charged=%d suppressed=%d",
			countReceipts(disk, "restart-charged"), countReceipts(disk, "restart-suppressed"))
	}
	firstRelease := ledger.Charges[0].At.Add(ledger.Window())

	// While the window remains closed the service must not spawn a replacement.
	time.Sleep(250 * time.Millisecond)
	view, err := super.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	held := serviceView(view, "svc")
	if held.Budget == nil || !held.Budget.Suppressed || held.Instance.Generation != 2 {
		t.Fatalf("service escaped the budget gate early: %+v", held)
	}

	// At the earliest release exactly one new instance joins normal convergence.
	released := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Phase == "ready" && view.Budget != nil && view.Budget.Used == 1
	})
	if released.Instance.Generation != 3 {
		t.Fatalf("only generation 3 may start at release, got %d", released.Instance.Generation)
	}
	if released.Budget.EarliestRelease != nil {
		// After a slot frees the view must not advertise a stale release time.
		t.Fatalf("available budget should not carry a release time: %+v", released.Budget)
	}
	if got := released.Instance.StartedAt; got.Before(firstRelease.Add(-250 * time.Millisecond)) {
		t.Fatalf("replacement started %v before the earliest release %v", got, firstRelease)
	}
}

func TestRestartBudgetSurvivesReopenWithConsumedQuota(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, "state")
	exitFile := filepath.Join(work, "exit")
	cleanFile := filepath.Join(work, "clean")
	manifest := budgetManifest("on-failure", 1, 1500, exitFile, cleanFile)

	open := func() (*state.Store, *Supervisor) {
		store, err := state.OpenWriter(dir)
		if err != nil {
			t.Fatal(err)
		}
		super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
		if err != nil {
			t.Fatal(err)
		}
		return store, super
	}

	store, super := open()
	awaitReady(t, super, 1)
	triggerExit(t, exitFile)
	awaitBackoff(t, super, 1)
	suppressed := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Budget != nil && view.Budget.Suppressed
	})
	releaseAt := *suppressed.Budget.EarliestRelease
	if err := super.Close(); err != nil {
		t.Fatal(err)
	}
	store.Close()

	disk, err := state.Read(dir)
	if err != nil || len(disk.Ledgers["svc"].Charges) != 1 {
		t.Fatalf("charge must survive shutdown: %+v %v", disk.Ledgers, err)
	}

	// Reopen must continue judging against the same already-deducted quota:
	// the service stays suppressed until the original release time.
	store, super = open()
	defer super.Close()
	defer store.Close()
	held := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Budget != nil && view.Budget.Suppressed
	})
	if held.Budget.Used != 1 || held.Budget.Available != 0 {
		t.Fatalf("reopen reset the consumed quota: %+v", held.Budget)
	}
	if !held.Budget.EarliestRelease.Equal(releaseAt) {
		t.Fatalf("release time changed across reopen: %v want %v", held.Budget.EarliestRelease, releaseAt)
	}
	// At the persisted release time exactly one replacement joins convergence.
	awaitReady(t, super, 2)
}

func TestOperatorPauseAndCleanExitDoNotConsumeBudget(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, "state")
	exitFile := filepath.Join(work, "exit")
	cleanFile := filepath.Join(work, "clean")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// "always" restarts even on clean exits, which lets us prove clean exits
	// bypass the budget while abnormal exits still consume it.
	manifest := budgetManifest("always", 2, 2000, exitFile, cleanFile)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	ctx := context.Background()
	awaitReady(t, super, 1)

	if _, err := super.Pause(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	awaitInactive(t, super, 1)
	if _, err := super.Resume(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	awaitReady(t, super, 2)

	// A clean exit restarts under mode "always" without charging the budget.
	triggerExit(t, cleanFile)
	awaitBackoff(t, super, 2)
	awaitReady(t, super, 3)
	snapshot, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ledger, exists := snapshot.Ledgers["svc"]; exists && ledger.Used(engineNow(super)) != 0 {
		t.Fatalf("pause and clean exit must not charge the budget: %+v", ledger)
	}

	// Abnormal exits still consume the quota and can exhaust it. Each request
	// is posted only after the replacement generation is serving.
	triggerExit(t, exitFile)
	awaitBackoff(t, super, 3)
	awaitReady(t, super, 4)
	triggerExit(t, exitFile)
	awaitBackoff(t, super, 4)
	suppressed := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Budget != nil && view.Budget.Suppressed
	})
	if suppressed.Budget.Used != 2 {
		t.Fatalf("abnormal exits must consume the full budget: %+v", suppressed.Budget)
	}
}

// engineNow reads the supervisor clock through a status round trip; the tests
// use the wall clock, so time.Now is equivalent for ledger inspection.
func engineNow(_ *Supervisor) time.Time { return time.Now().UTC() }

func TestResumeCannotPardonAnExhaustedBudget(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(work, "state")
	exitFile := filepath.Join(work, "exit")
	cleanFile := filepath.Join(work, "clean")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := budgetManifest("on-failure", 1, 1500, exitFile, cleanFile)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	ctx := context.Background()
	awaitReady(t, super, 1)

	triggerExit(t, exitFile)
	awaitBackoff(t, super, 1)
	suppressed := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Budget != nil && view.Budget.Suppressed
	})
	releaseAt := *suppressed.Budget.EarliestRelease

	// Pause and resume while the budget is still consumed: the service must
	// stay suppressed against the same release time rather than restart early.
	if _, err := super.Pause(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	if _, err := super.Resume(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	held := awaitBudget(t, super, func(view ServiceView) bool {
		return view.Budget != nil && view.Budget.Suppressed
	})
	if held.Budget.Used != 1 || held.Budget.Available != 0 {
		t.Fatalf("resume reset the consumed budget: %+v", held.Budget)
	}
	if !held.Budget.EarliestRelease.Equal(releaseAt) {
		t.Fatalf("release time changed after resume: %v want %v", held.Budget.EarliestRelease, releaseAt)
	}
	// The release still admits exactly one replacement through normal
	// dependency convergence.
	awaitReady(t, super, 2)
}
