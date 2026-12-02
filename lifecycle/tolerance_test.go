package lifecycle

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

// healthFileFixture is a child entry point whose /ready behavior is controlled
// at runtime through a file, so an already supervised process can be switched
// between healthy, refusing and timing out without a restart.
func TestHealthFileFixtureProcess(t *testing.T) {
	if os.Getenv("CONTROLLED_FILE_CHILD") != "true" {
		return
	}
	runHealthFileFixture(t)
}

func healthManifest(t *testing.T, tolerance, every int) (graph.Manifest, string) {
	t.Helper()
	return healthManifestWithStartup(t, tolerance, every, 4000)
}

func healthManifestWithStartup(t *testing.T, tolerance, every, startup int) (graph.Manifest, string) {
	t.Helper()
	dir := t.TempDir()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	env := func(name string) map[string]string {
		return map[string]string{
			"CONTROLLED_FILE_CHILD":  "true",
			"CONTROLLED_HEALTH_DIR":  dir,
			"CONTROLLED_HEALTH_NAME": name,
		}
	}
	child := graph.Service{
		Command: []string{program, "-test.run=^TestHealthFileFixtureProcess$"},
		Env:     env("service"),
		Probe: graph.Probe{
			EveryMS: every, TimeoutMS: 120, StartupMS: startup, ToleranceMS: tolerance,
		},
		Restart: graph.Restart{BaseMS: 100, MaximumMS: 400, StableMS: 60000},
	}
	dependent := child
	dependent.Env = env("dependent")
	dependent.After = []string{"service"}
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"service": child, "dependent": dependent,
	}}
	return manifest, dir
}

func setHealthMode(t *testing.T, dir, name, mode string) {
	t.Helper()
	path := filepath.Join(dir, name+".health")
	if mode == "" {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return
	}
	if err := os.WriteFile(path, []byte(mode), 0600); err != nil {
		t.Fatal(err)
	}
}

func startHealthSupervisor(t *testing.T, manifest graph.Manifest) (*Supervisor, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 5 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { super.Close() })
	return super, dir
}

func serviceIn(view View, name string) ServiceView {
	for _, service := range view.Services {
		if service.Name == name {
			return service
		}
	}
	return ServiceView{Name: name}
}

func TestReadyServiceToleratesShortInterruptionAndKeepsProcess(t *testing.T) {
	manifest, healthDir := healthManifest(t, 1000, 25)
	super, _ := startHealthSupervisor(t, manifest)
	ready := awaitView(t, super, allReady)
	origin := serviceIn(ready, "service")
	originPID, originGen := origin.Instance.Identity.PID, origin.Instance.Generation
	depGen := serviceIn(ready, "dependent").Instance.Generation

	setHealthMode(t, healthDir, "service", "refuse")
	view := awaitView(t, super, func(view View) bool {
		return serviceIn(view, "service").Phase == string(state.Degraded)
	})
	degraded := serviceIn(view, "service")
	if degraded.Endpoint == "" {
		t.Fatal("degraded service lost its endpoint")
	}
	if degraded.Instance.Identity.PID != originPID {
		t.Fatal("degraded service replaced its process")
	}
	if dep := serviceIn(view, "dependent"); dep.Phase != "ready" || dep.Instance.Generation != depGen {
		t.Fatalf("consumer disturbed during tolerance window: %+v", dep)
	}

	setHealthMode(t, healthDir, "service", "")
	restored := awaitView(t, super, allReady)
	if got := serviceIn(restored, "service"); got.Instance.Identity.PID != originPID ||
		got.Instance.Generation != originGen {
		t.Fatalf("process was replaced after recovery: %+v", got)
	}
	if dep := serviceIn(restored, "dependent"); dep.Instance.Generation != depGen {
		t.Fatalf("consumer restarted after dependency recovery: %+v", dep)
	}

	snapshot, err := super.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var sawDegraded, sawRestored bool
	for _, receipt := range snapshot.Receipts {
		if receipt.Service != "service" {
			continue
		}
		switch receipt.Kind {
		case "health-degraded":
			sawDegraded = true
		case "health-restored":
			sawRestored = true
		}
	}
	if !sawDegraded || !sawRestored {
		t.Fatalf("missing tolerance receipts: degraded=%t restored=%t", sawDegraded, sawRestored)
	}
}

func TestPersistentFailureStopsAtWindowEndAndBacksOffFromExit(t *testing.T) {
	manifest, healthDir := healthManifest(t, 250, 25)
	super, _ := startHealthSupervisor(t, manifest)
	ready := awaitView(t, super, allReady)
	origin := serviceIn(ready, "service")
	gen, pid := origin.Instance.Generation, origin.Instance.Identity.PID

	setHealthMode(t, healthDir, "service", "refuse")
	awaitView(t, super, func(view View) bool {
		return serviceIn(view, "service").Phase == string(state.Degraded)
	})
	awaitView(t, super, func(view View) bool {
		service := serviceIn(view, "service")
		return service.Phase == string(state.Backoff) && service.Instance.Generation == gen
	})

	snapshot, err := super.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	record := snapshot.Instances["service"]
	if record.Phase != state.Backoff || record.RetryAt == nil || record.Failures == 0 {
		t.Fatalf("unexpected post-window record: %+v", record)
	}
	if record.FinishedAt == nil || !record.RetryAt.After(*record.FinishedAt) {
		t.Fatal("retry schedule was not anchored to the real process exit")
	}
	if record.Signal == "" && record.ExitCode == nil {
		t.Fatal("exited generation lacks termination evidence")
	}
	inspector, err := runtime.LinuxInspector()
	if err != nil {
		t.Fatal(err)
	}
	if alive, err := inspector.Matches(state.Identity{PID: pid,
		StartTicks: origin.Instance.Identity.StartTicks, BootID: origin.Instance.Identity.BootID}); err != nil || alive {
		t.Fatalf("old process still live after window-end stop: %t, %v", alive, err)
	}

	// Recovery restarts under the normal backoff schedule.
	setHealthMode(t, healthDir, "service", "")
	next := awaitView(t, super, allReady)
	if got := serviceIn(next, "service"); got.Instance.Generation <= gen {
		t.Fatalf("generation did not advance after restart: %+v", got)
	}
}

func TestWithoutWindowFailureRevokesReadinessImmediately(t *testing.T) {
	manifest, healthDir := healthManifest(t, 0, 25)
	super, _ := startHealthSupervisor(t, manifest)
	ready := awaitView(t, super, allReady)
	gen := serviceIn(ready, "service").Instance.Generation

	setHealthMode(t, healthDir, "service", "refuse")
	view := awaitView(t, super, func(view View) bool {
		service := serviceIn(view, "service")
		return service.Instance != nil && service.Instance.Generation == gen &&
			(service.Phase == string(state.Stopping) || !service.Instance.Phase.Active())
	})
	if serviceIn(view, "service").Phase == string(state.Degraded) {
		t.Fatal("service degraded despite no configured tolerance window")
	}
}

func TestKernelConfirmedExitBypassesToleranceAndCascades(t *testing.T) {
	manifest, _ := healthManifest(t, 5000, 25)
	super, _ := startHealthSupervisor(t, manifest)
	ready := awaitView(t, super, allReady)
	origin := serviceIn(ready, "service")

	if err := syscall.Kill(origin.Instance.Identity.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	awaitView(t, super, func(view View) bool {
		originView := serviceIn(view, "service")
		dep := serviceIn(view, "dependent")
		originDown := !originView.Instance.Phase.Active() || originView.Phase == string(state.Stopping)
		depDown := dep.Phase == string(state.Stopping) || !dep.Instance.Phase.Active()
		return originDown && depDown
	})
}

func TestTimeoutFailuresAreToleratedWithinWindow(t *testing.T) {
	manifest, healthDir := healthManifest(t, 1000, 40)
	super, _ := startHealthSupervisor(t, manifest)
	awaitView(t, super, allReady)

	setHealthMode(t, healthDir, "service", "timeout")
	awaitView(t, super, func(view View) bool {
		return serviceIn(view, "service").Phase == string(state.Degraded)
	})
	setHealthMode(t, healthDir, "service", "")
	awaitView(t, super, allReady)
}

func TestStartupFailuresDoNotEnterToleranceWindow(t *testing.T) {
	// Short startup deadline so refusal ends startup quickly; the tolerance
	// window is deliberately long and must remain irrelevant until ready.
	manifest, healthDir := healthManifestWithStartup(t, 5000, 25, 400)
	setHealthMode(t, healthDir, "service", "refuse")
	super, _ := startHealthSupervisor(t, manifest)

	awaitView(t, super, func(view View) bool {
		service := serviceIn(view, "service")
		return service.Instance != nil && service.Phase == string(state.Backoff)
	})
	history, err := super.History(context.Background(), state.HistoryQuery{Service: "service", Limit: state.MaxHistoryQuery})
	if err != nil {
		t.Fatal(err)
	}
	for _, receipt := range history.Receipts {
		if receipt.Phase == state.Degraded || receipt.Kind == "health-degraded" {
			t.Fatalf("startup failure entered the tolerance window: %+v", receipt)
		}
	}
	// Dependent must never start while its dependency never reaches ready.
	view, err := super.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if dep := serviceIn(view, "dependent"); dep.Instance != nil && dep.Instance.Phase.Active() {
		t.Fatalf("dependent started without a ready dependency: %+v", dep)
	}
}
