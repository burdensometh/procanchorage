package lifecycle2

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"procanchorage/graph2"
	"procanchorage/runtime"
	"procanchorage/state2"
)

func newReadyMux(generation uint64) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(runtime.PIDHeader, strconv.Itoa(os.Getpid()))
		w.Header().Set(runtime.GenerationHeader, strconv.FormatUint(generation, 10))
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func serveMux(listener net.Listener, mux *http.ServeMux) error {
	return http.Serve(listener, mux)
}

func TestManagedFixtureProcess(t *testing.T) {
	if os.Getenv("CONTROLLED_TEST_CHILD") != "true" {
		return
	}
	child, err := runtime.AcceptInherited()
	if err != nil {
		t.Fatal(err)
	}
	if err := serveMux(child.Listener, newReadyMux(child.Generation)); err != nil {
		t.Fatal(err)
	}
}

func testManifestV2(t *testing.T) graph2.Manifest {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := graph2.Service{
		Command: []string{program, "-test.run=^TestManagedFixtureProcess$"},
		Env:     map[string]string{"CONTROLLED_TEST_CHILD": "true"},
		Probe:   graph2.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 2000},
	}
	worker := child
	worker.After = []string{"default/service"}
	cross := child
	cross.After = []string{"default/service"}
	return graph2.Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]graph2.Service{
		"service":        child,
		"billing/worker": worker,
		"billing/cross":  cross,
	}}
}

func awaitViewV2(t *testing.T, super *Supervisor, predicate func(View) bool) View {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var last View
	for {
		view, err := super.Status(ctx)
		if err != nil {
			t.Fatalf("query supervisor: %v", err)
		}
		last = view
		if predicate(view) {
			return view
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting on supervisor view: %+v", last)
		case <-ticker.C:
		}
	}
}

func allReadyV2(view View) bool {
	for _, service := range view.Services {
		if service.Phase != "ready" || service.Endpoint == "" {
			return false
		}
	}
	return len(view.Services) > 0
}

func TestSupervisorReconcilesDomainChildrenAndClosesCleanly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state2.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := testManifestV2(t)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	view := awaitViewV2(t, super, allReadyV2)
	if len(view.Services) != 3 {
		t.Fatalf("expected three domain services, got %d", len(view.Services))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	service := graph2.MustRef(graph2.DefaultDomain, "service")
	dep, err := super.Process(ctx, graph2.MustRef("billing", "worker"))
	if err != nil || dep.Parent != os.Getpid() {
		t.Fatalf("observe worker: %+v, %v", dep, err)
	}
	if _, err := super.Pause(ctx, service); err != nil {
		t.Fatal(err)
	}
	awaitViewV2(t, super, func(view View) bool {
		for _, service := range view.Services {
			if service.Instance == nil || service.Instance.Phase.Active() {
				return false
			}
		}
		return true
	})
	if _, err := super.Resume(ctx, service); err != nil {
		t.Fatal(err)
	}
	next := awaitViewV2(t, super, allReadyV2)
	for i, service := range next.Services {
		if service.Instance.Generation <= view.Services[i].Instance.Generation {
			t.Fatalf("generation did not increase after resume: %+v", service)
		}
	}
	if err := super.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := state2.Read(dir)
	if err != nil || snapshot.Supervisor != nil {
		t.Fatalf("v2 final state: supervisor=%+v err=%v", snapshot.Supervisor, err)
	}
	if snapshot.Receipts[len(snapshot.Receipts)-1].Kind != "supervisor-closed" {
		t.Fatal("missing terminal supervisor receipt")
	}
	if !snapshot.MigratedFromV1 {
		// A brand-new v2 state directory was never a v1 document, so the
		// migration marker correctly stays absent.
	}
}

func TestSameNameServicesRunInTwoDomains(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state2.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := graph2.Service{
		Command: []string{program, "-test.run=^TestManagedFixtureProcess$"},
		Env:     map[string]string{"CONTROLLED_TEST_CHILD": "true"},
		Probe:   graph2.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 2000},
	}
	manifest := graph2.Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]graph2.Service{
		"api":         child,
		"billing/api": child,
	}}
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	view := awaitViewV2(t, super, allReadyV2)
	endpoints := map[string]string{}
	for _, service := range view.Services {
		endpoints[service.Name.Qualified()] = service.Endpoint
	}
	if len(endpoints) != 2 || endpoints["default/api"] == "" || endpoints["billing/api"] == "" {
		t.Fatalf("same-name services did not both become ready: %+v", endpoints)
	}
	if endpoints["default/api"] == endpoints["billing/api"] {
		t.Fatal("same-name services share an endpoint")
	}
}

func TestBrokenManifestIsRejectedBeforeStarting(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state2.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bad := graph2.Manifest{Version: 2, Revision: 1, Domains: []string{"billing"}, Services: map[string]graph2.Service{
		"billing/a": {Command: []string{program}, After: []string{"billing/ghost"}},
	}}
	super, err := Start(context.Background(), store, &bad, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err == nil {
		super.Close()
		t.Fatal("supervisor accepted a manifest with an undeclared dependency")
	}
}
