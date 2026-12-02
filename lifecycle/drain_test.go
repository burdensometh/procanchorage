package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

// TestManagedSlowStopFixture is a supervised child that lets an accepted
// /hold request finish during graceful termination. The parent test controls
// the request through marker files in CONTROLLED_WORK_DIR.
func TestManagedSlowStopFixture(t *testing.T) {
	if os.Getenv("CONTROLLED_TEST_CHILD") != "slow" {
		return
	}
	dir := os.Getenv("CONTROLLED_WORK_DIR")
	child, err := runtime.AcceptInherited()
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	setIdentity := func(writer http.ResponseWriter) {
		writer.Header().Set(runtime.PIDHeader, strconv.Itoa(os.Getpid()))
		writer.Header().Set(runtime.GenerationHeader, strconv.FormatUint(child.Generation, 10))
	}
	mux.HandleFunc("/ready", func(writer http.ResponseWriter, _ *http.Request) {
		setIdentity(writer)
		writer.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/hold", func(writer http.ResponseWriter, request *http.Request) {
		setIdentity(writer)
		if err := os.WriteFile(filepath.Join(dir, "started"), []byte("in flight\n"), 0600); err != nil {
			http.Error(writer, err.Error(), http.StatusInternalServerError)
			return
		}
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := os.Stat(filepath.Join(dir, "release")); err == nil {
				writer.WriteHeader(http.StatusNoContent)
				return
			}
			select {
			case <-request.Context().Done():
				return
			case <-tick.C:
			}
		}
	})
	server := &http.Server{Handler: mux}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	drained := make(chan struct{})
	go func() {
		<-signals
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		close(drained)
	}()
	if err := server.Serve(child.Listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		t.Fatal(err)
	}
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
	}
}

func drainManifest(t *testing.T) graph.Manifest {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	service := func(after ...string) graph.Service {
		return graph.Service{
			Command: []string{program, "-test.run=^TestManagedFixtureProcess$"},
			Env:     map[string]string{"CONTROLLED_TEST_CHILD": "true"},
			After:   after,
			Probe:   graph.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 2000},
		}
	}
	return graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"base":   service(),
		"solo":   service(),
		"shared": service("base"),
		"app":    service("shared"),
		"keeper": service("shared"),
	}}
}

func slowManifest(t *testing.T, workDir string, stopMS int) graph.Manifest {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"slow": {
			Command: []string{program, "-test.run=^TestManagedSlowStopFixture$"},
			Env:     map[string]string{"CONTROLLED_TEST_CHILD": "slow", "CONTROLLED_WORK_DIR": workDir},
			Probe:   graph.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 2000},
			StopMS:  stopMS,
		},
	}}
}

func servicePhases(view View) (map[string]string, map[string]bool) {
	phases := make(map[string]string, len(view.Services))
	desired := make(map[string]bool, len(view.Services))
	for _, service := range view.Services {
		phases[service.Name] = service.Phase
		desired[service.Name] = service.Desired
	}
	return phases, desired
}

func TestDrainProtectsSharedDependenciesAndSurvivesRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := drainManifest(t)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	awaitView(t, super, allReady)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	result, err := super.Drain(ctx, []string{"app", "shared", "base", "solo", "app"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Changed || !slices.Equal(result.Scope, []string{"app", "base", "shared", "solo"}) {
		t.Fatalf("unexpected drain scope: %+v", result)
	}
	if !slices.Equal(result.Draining, []string{"solo", "app"}) {
		t.Fatalf("unexpected drain order: %+v", result.Draining)
	}
	if len(result.Protected) != 2 ||
		result.Protected[0].Service != "base" || result.Protected[0].Reason != `still serving protected service "shared"` ||
		result.Protected[1].Service != "shared" || result.Protected[1].Reason != `still serving active consumer "keeper" outside the drain scope` {
		t.Fatalf("unexpected protection outcome: %+v", result.Protected)
	}

	view := awaitView(t, super, func(view View) bool {
		phases, _ := servicePhases(view)
		return phases["app"] == "drained" && phases["solo"] == "drained" &&
			phases["base"] == "ready" && phases["shared"] == "ready" && phases["keeper"] == "ready"
	})
	if view.Drain == nil || !slices.Equal(view.Drain.Scope, result.Scope) || len(view.Drain.Protected) != 2 {
		t.Fatalf("status view lacks the persisted drain intent: %+v", view.Drain)
	}

	// The whole intent is committed to the v1 document as one record.
	snapshot, err := state.Read(dir)
	if err != nil || snapshot.Drain == nil || !slices.Equal(snapshot.Drain.Scope, result.Scope) ||
		len(snapshot.Drain.Protected) != 2 || snapshot.Drain.Protected[1].Reason == "" {
		t.Fatalf("persisted v1 drain intent: %+v, %v", snapshot.Drain, err)
	}

	// Repeating the identical drain is a no-op and commits no second intent.
	again, err := super.Drain(ctx, []string{"solo", "base", "shared", "app"})
	if err != nil || again.Changed || !slices.Equal(again.Protected, result.Protected) {
		t.Fatalf("repeated drain was not idempotent: %+v, %v", again, err)
	}
	snap, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	drainReceipts := 0
	for _, receipt := range snap.Receipts {
		if receipt.Kind == "operator-drained" {
			drainReceipts++
		}
	}
	if drainReceipts != 1 {
		t.Fatalf("repeated drain committed another intent: %d operator-drained receipts", drainReceipts)
	}

	// A restart keeps the scope stopped and the protection outcome intact.
	if err := super.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Start(context.Background(), store, nil, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	view = awaitView(t, restarted, func(view View) bool {
		phases, desired := servicePhases(view)
		return phases["base"] == "ready" && phases["shared"] == "ready" && phases["keeper"] == "ready" &&
			phases["app"] == "drained" && phases["solo"] == "drained" &&
			!desired["app"] && !desired["solo"] && desired["base"] && desired["shared"] && desired["keeper"]
	})
	if view.Drain == nil || !slices.Equal(view.Drain.Scope, result.Scope) ||
		!slices.Equal(view.Drain.Protected, result.Protected) {
		t.Fatalf("drain intent did not survive the restart: %+v", view.Drain)
	}

	// Resuming lifts one service back out of the persisted scope.
	if _, err := restarted.Resume(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	awaitView(t, restarted, func(view View) bool {
		phases, desired := servicePhases(view)
		return phases["app"] == "ready" && desired["app"]
	})
	snap, err = restarted.Snapshot(ctx)
	if err != nil || snap.Drain == nil || !slices.Equal(snap.Drain.Scope, []string{"base", "shared", "solo"}) {
		t.Fatalf("resume did not lift the service from the drain scope: %+v, %v", snap.Drain, err)
	}
}

func TestDrainStopsConsumersBeforeDependencies(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := testManifest(t)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	awaitView(t, super, allReady)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	result, err := super.Drain(ctx, []string{"service", "dependent"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Protected) != 0 || !slices.Equal(result.Draining, []string{"dependent", "service"}) {
		t.Fatalf("unexpected drain plan: %+v", result)
	}
	awaitView(t, super, func(view View) bool {
		phases, _ := servicePhases(view)
		return phases["service"] == "drained" && phases["dependent"] == "drained"
	})
	snap, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var consumerExited, dependencyStop uint64
	for _, receipt := range snap.Receipts {
		if receipt.Kind == "child-exited" && receipt.Service == "dependent" {
			consumerExited = receipt.Seq
		}
		if receipt.Kind == "stop-requested" && receipt.Service == "service" {
			dependencyStop = receipt.Seq
		}
	}
	if consumerExited == 0 || dependencyStop == 0 || consumerExited > dependencyStop {
		t.Fatalf("dependency was terminated before its consumer: consumer exited at %d, dependency stop at %d",
			consumerExited, dependencyStop)
	}
}

func TestDrainIgnoresConsumersThatAreNotRunning(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := testManifest(t)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	awaitView(t, super, allReady)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	if _, err := super.Pause(ctx, "dependent"); err != nil {
		t.Fatal(err)
	}
	awaitView(t, super, func(view View) bool {
		for _, service := range view.Services {
			if service.Name == "dependent" {
				return service.Instance != nil && !service.Instance.Phase.Active()
			}
		}
		return false
	})
	result, err := super.Drain(ctx, []string{"service"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Protected) != 0 || !slices.Equal(result.Draining, []string{"service"}) {
		t.Fatalf("stopped out-of-scope consumer still protected the dependency: %+v", result)
	}
	awaitView(t, super, func(view View) bool {
		phases, _ := servicePhases(view)
		return phases["service"] == "drained"
	})
}

func TestDrainRejectsInvalidScopesAtomically(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := testManifest(t)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	if _, err := super.Drain(ctx, nil); err == nil {
		t.Fatal("accepted an empty drain scope")
	}
	var problem *Problem
	if _, err := super.Drain(ctx, []string{"ghost"}); !errors.As(err, &problem) || problem.Kind != "not-found" {
		t.Fatalf("unknown service rejection: %v", err)
	}
	if _, err := super.Drain(ctx, []string{"UPPER"}); !errors.As(err, &problem) || problem.Kind != "bad-request" {
		t.Fatalf("invalid name rejection: %v", err)
	}
	snap, err := super.Snapshot(ctx)
	if err != nil || snap.Drain != nil {
		t.Fatalf("rejected drains left a persisted intent: %+v, %v", snap.Drain, err)
	}
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func slowEndpoint(t *testing.T, super *Supervisor) string {
	t.Helper()
	view := awaitView(t, super, allReady)
	for _, service := range view.Services {
		if service.Name == "slow" {
			return service.Endpoint
		}
	}
	t.Fatalf("slow service lacks an endpoint: %+v", view.Services)
	return ""
}

func TestDrainLetsAcceptedRequestsFinishWithinStopDeadline(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := slowManifest(t, work, 3000)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	endpoint := slowEndpoint(t, super)

	client := &http.Client{Timeout: 10 * time.Second}
	completed := make(chan error, 1)
	go func() {
		response, err := client.Get(fmt.Sprintf("http://%s/hold", endpoint))
		if err == nil {
			response.Body.Close()
		}
		completed <- err
	}()
	waitForFile(t, filepath.Join(work, "started"))

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	result, err := super.Drain(ctx, []string{"slow"})
	if err != nil || !result.Changed || !slices.Equal(result.Draining, []string{"slow"}) {
		t.Fatalf("drain: %+v, %v", result, err)
	}
	// The accepted request is still running: the child must be draining, not killed.
	time.Sleep(300 * time.Millisecond)
	view, err := super.Status(ctx)
	if err != nil || view.Services[0].Phase != "stopping" {
		t.Fatalf("child did not drain gracefully around an accepted request: %+v, %v", view.Services[0], err)
	}
	if err := os.WriteFile(filepath.Join(work, "release"), []byte("done\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := <-completed; err != nil {
		t.Fatalf("accepted request did not complete within the stop deadline: %v", err)
	}
	awaitView(t, super, func(view View) bool {
		phases, _ := servicePhases(view)
		return phases["slow"] == "drained"
	})
	snap, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, receipt := range snap.Receipts {
		if receipt.Kind == "stop-escalated" {
			t.Fatalf("supervisor escalated although the request finished within the deadline: %+v", receipt)
		}
	}
}

func TestDrainEscalatesWhenStopDeadlinePasses(t *testing.T) {
	work := t.TempDir()
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := slowManifest(t, work, 100)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	endpoint := slowEndpoint(t, super)

	client := &http.Client{Timeout: 10 * time.Second}
	completed := make(chan error, 1)
	go func() {
		response, err := client.Get(fmt.Sprintf("http://%s/hold", endpoint))
		if err == nil {
			response.Body.Close()
		}
		completed <- err
	}()
	waitForFile(t, filepath.Join(work, "started"))

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if _, err := super.Drain(ctx, []string{"slow"}); err != nil {
		t.Fatal(err)
	}
	// The request is never released, so the stop deadline expires.
	awaitView(t, super, func(view View) bool {
		phases, _ := servicePhases(view)
		return phases["slow"] == "drained"
	})
	<-completed
	snap, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var escalated, killed bool
	for _, receipt := range snap.Receipts {
		if receipt.Service != "slow" {
			continue
		}
		escalated = escalated || receipt.Kind == "stop-escalated"
		killed = killed || (receipt.Kind == "child-exited" && receipt.Signal != "")
	}
	if !escalated || !killed {
		t.Fatalf("stop deadline did not escalate: escalated=%t killed=%t", escalated, killed)
	}
}
