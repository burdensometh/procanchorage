package lifecycle

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/state"
)

func fixtureService(t *testing.T, env map[string]string) graph.Service {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	variables := map[string]string{"CONTROLLED_TEST_CHILD": "true"}
	for key, value := range env {
		variables[key] = value
	}
	return graph.Service{
		Command: []string{program, "-test.run=^TestManagedFixtureProcess$"},
		Env:     variables,
		Probe:   graph.Probe{EveryMS: 30, TimeoutMS: 1500, StartupMS: 6000},
	}
}

func startSupervisor(t *testing.T, manifest graph.Manifest, limits Limits) *Supervisor {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	super, err := Start(context.Background(), store, &manifest, Options{Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { super.Close() })
	return super
}

func receipts(t *testing.T, super *Supervisor) []state.Receipt {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	page, err := super.History(ctx, state.HistoryQuery{Limit: state.MaxHistoryQuery})
	if err != nil {
		t.Fatal(err)
	}
	if page.More {
		t.Fatal("receipt page does not cover the whole test")
	}
	return page.Receipts
}

func firstIndex(events []state.Receipt, kind, service string) int {
	for i, receipt := range events {
		if receipt.Kind == kind && receipt.Service == service {
			return i
		}
	}
	return -1
}

// maxInflight replays receipts to find the largest number of children that
// were created and still waiting for readiness at the same time.
func maxInflight(events []state.Receipt) int {
	waiting := make(map[string]bool)
	peak := 0
	for _, receipt := range events {
		switch receipt.Kind {
		case "child-started":
			waiting[receipt.Service] = true
		case "child-ready", "child-start-failed", "child-exited", "health-revoked", "stop-requested":
			delete(waiting, receipt.Service)
		}
		peak = max(peak, len(waiting))
	}
	return peak
}

func readyServices(names ...string) func(View) bool {
	return func(view View) bool {
		ready := make(map[string]bool, len(view.Services))
		for _, service := range view.Services {
			ready[service.Name] = service.Phase == "ready" && service.Endpoint != ""
		}
		for _, name := range names {
			if !ready[name] {
				return false
			}
		}
		return true
	}
}

func TestDefaultStartupLimitIsSerial(t *testing.T) {
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"alpha": fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "300"}),
		"bravo": fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "300"}),
	}}
	super := startSupervisor(t, manifest, Limits{Tick: 10 * time.Millisecond})
	awaitView(t, super, allReady)
	events := receipts(t, super)
	if peak := maxInflight(events); peak != 1 {
		t.Fatalf("default limit allowed %d concurrent startups", peak)
	}
	if firstIndex(events, "child-started", "bravo") < firstIndex(events, "child-ready", "alpha") {
		t.Fatal("second child was created before the first one reported ready")
	}
}

func TestParallelStartsUseFreeSlots(t *testing.T) {
	dependent := fixtureService(t, nil)
	dependent.After = []string{"slow"}
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"slow":        fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "400"}),
		"independent": fixtureService(t, nil),
		"dependent":   dependent,
	}}
	super := startSupervisor(t, manifest, Limits{Tick: 10 * time.Millisecond, MaxStarting: 2})
	awaitView(t, super, allReady)
	events := receipts(t, super)
	if peak := maxInflight(events); peak != 2 {
		t.Fatalf("expected exactly 2 concurrent startups, saw %d", peak)
	}
	// An unrelated ready-to-run service takes a free slot while slow still waits.
	if firstIndex(events, "child-started", "independent") > firstIndex(events, "child-ready", "slow") {
		t.Fatal("independent service did not start while slow was still starting")
	}
	// A child never starts before its direct dependency is truly ready.
	if firstIndex(events, "child-started", "dependent") < firstIndex(events, "child-ready", "slow") {
		t.Fatal("dependent started before its dependency reported ready")
	}
}

func TestReapplyWhileStartingDoesNotDuplicate(t *testing.T) {
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"alpha": fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "400"}),
		"bravo": fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "400"}),
	}}
	super := startSupervisor(t, manifest, Limits{Tick: 10 * time.Millisecond, MaxStarting: 2})
	awaitView(t, super, func(view View) bool {
		starting := 0
		for _, service := range view.Services {
			if service.Phase == "starting" {
				starting++
			}
		}
		return starting == 2
	})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for range 3 {
		plan, err := super.Apply(ctx, manifest)
		if err != nil {
			t.Fatal(err)
		}
		if plan.From != plan.To || len(plan.Add) != 0 || len(plan.Stop) != 0 {
			t.Fatalf("identical reapply was not a no-op: %+v", plan)
		}
	}
	// A new revision declaring the same services must not duplicate them either.
	bumped := manifest
	bumped.Revision = 2
	plan, err := super.Apply(ctx, bumped)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Stop) != 0 {
		t.Fatalf("unchanged services were stopped: %+v", plan)
	}
	awaitView(t, super, allReady)
	view, err := super.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if view.Stats.Spawned != 2 {
		t.Fatalf("expected exactly 2 spawned children, got %d", view.Stats.Spawned)
	}
	snapshot, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.LastGeneration != 2 {
		t.Fatalf("expected 2 generations, got %d", snapshot.LastGeneration)
	}
	for name, instance := range snapshot.Instances {
		if instance.Phase != state.Ready {
			t.Fatalf("service %s in phase %s after reapply", name, instance.Phase)
		}
	}
}

func TestExitReleasesStartupSlot(t *testing.T) {
	flaky := fixtureService(t, map[string]string{"CONTROLLED_TEST_EXIT_MS": "50"})
	flaky.Restart = graph.Restart{Mode: "never"}
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"flaky":   flaky,
		"slow":    fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "500"}),
		"waiting": fixtureService(t, nil),
	}}
	super := startSupervisor(t, manifest, Limits{Tick: 10 * time.Millisecond, MaxStarting: 2})
	awaitView(t, super, readyServices("slow", "waiting"))
	events := receipts(t, super)
	if peak := maxInflight(events); peak > 2 {
		t.Fatalf("startup limit exceeded: %d concurrent startups", peak)
	}
	if firstIndex(events, "child-started", "waiting") > firstIndex(events, "child-ready", "slow") {
		t.Fatal("exit of an unrelated child did not release its startup slot")
	}
}

func TestStartupTimeoutReleasesSlot(t *testing.T) {
	stuck := fixtureService(t, map[string]string{"CONTROLLED_TEST_NEVER_READY": "1"})
	stuck.Probe = graph.Probe{EveryMS: 30, TimeoutMS: 50, StartupMS: 100}
	stuck.Restart = graph.Restart{Mode: "never"}
	manifest := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"slow":    fixtureService(t, map[string]string{"CONTROLLED_TEST_NOT_READY_MS": "500"}),
		"stuck":   stuck,
		"waiting": fixtureService(t, nil),
	}}
	super := startSupervisor(t, manifest, Limits{Tick: 10 * time.Millisecond, MaxStarting: 2})
	awaitView(t, super, readyServices("slow", "waiting"))
	events := receipts(t, super)
	if peak := maxInflight(events); peak > 2 {
		t.Fatalf("startup limit exceeded: %d concurrent startups", peak)
	}
	if firstIndex(events, "child-started", "waiting") > firstIndex(events, "child-ready", "slow") {
		t.Fatal("startup timeout did not release its slot")
	}
}

func TestStartRejectsInvalidMaxStarting(t *testing.T) {
	manifest := testManifest(t)
	for _, limit := range []int{-2, graph.MaxServices + 1} {
		dir := filepath.Join(t.TempDir(), "private")
		store, err := state.OpenWriter(dir)
		if err != nil {
			t.Fatal(err)
		}
		_, err = Start(context.Background(), store, &manifest, Options{Limits: Limits{MaxStarting: limit}})
		if err == nil {
			t.Fatalf("max starting %d was accepted", limit)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
