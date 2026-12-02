package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

func TestManagedFixtureProcess(t *testing.T) {
	if os.Getenv("CONTROLLED_TEST_CHILD") != "true" {
		return
	}
	if exitMS, _ := strconv.Atoi(os.Getenv("CONTROLLED_TEST_EXIT_MS")); exitMS > 0 {
		time.Sleep(time.Duration(exitMS) * time.Millisecond)
		os.Exit(1)
	}
	child, err := runtime.AcceptInherited()
	if err != nil {
		t.Fatal(err)
	}
	// CONTROLLED_TEST_NOT_READY_MS answers 503 until the delay has elapsed,
	// so probes stay fast and never block the supervising loop.
	notReadyMS, _ := strconv.Atoi(os.Getenv("CONTROLLED_TEST_NOT_READY_MS"))
	neverReady := os.Getenv("CONTROLLED_TEST_NEVER_READY") == "1"
	started := time.Now()
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if neverReady || time.Since(started) < time.Duration(notReadyMS)*time.Millisecond {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set(runtime.PIDHeader, strconv.Itoa(os.Getpid()))
		w.Header().Set(runtime.GenerationHeader, strconv.FormatUint(child.Generation, 10))
		w.WriteHeader(http.StatusNoContent)
	})
	if err := http.Serve(child.Listener, mux); err != nil {
		t.Fatal(err)
	}
}

func testManifest(t *testing.T) graph.Manifest {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := graph.Service{
		Command: []string{program, "-test.run=^TestManagedFixtureProcess$"},
		Env:     map[string]string{"CONTROLLED_TEST_CHILD": "true"},
		Probe:   graph.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 2000},
	}
	dependent := child
	dependent.After = []string{"service"}
	return graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"service": child, "dependent": dependent,
	}}
}

func awaitView(t *testing.T, super *Supervisor, predicate func(View) bool) View {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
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

func allReady(view View) bool {
	for _, service := range view.Services {
		if service.Phase != "ready" || service.Endpoint == "" {
			return false
		}
	}
	return len(view.Services) > 0
}

func TestSupervisorReconcilesChildrenAndClosesCleanly(t *testing.T) {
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
	view := awaitView(t, super, allReady)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	dep, err := super.Process(ctx, "dependent")
	if err != nil || dep.Parent != os.Getpid() {
		t.Fatalf("observe dependent: %+v, %v", dep, err)
	}
	if _, err := super.Pause(ctx, "service"); err != nil {
		t.Fatal(err)
	}
	awaitView(t, super, func(view View) bool {
		for _, service := range view.Services {
			if service.Instance == nil || service.Instance.Phase.Active() {
				return false
			}
		}
		return true
	})
	if _, err := super.Resume(ctx, "service"); err != nil {
		t.Fatal(err)
	}
	next := awaitView(t, super, allReady)
	for i, service := range next.Services {
		if service.Instance.Generation <= view.Services[i].Instance.Generation {
			t.Fatalf("generation did not increase after resume: %+v", service)
		}
	}
	if err := super.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := state.Read(dir)
	if err != nil || snapshot.Supervisor != nil || snapshot.LastGeneration != 4 {
		t.Fatalf("v1 final state: supervisor=%+v generation=%d err=%v", snapshot.Supervisor, snapshot.LastGeneration, err)
	}
	if snapshot.Receipts[len(snapshot.Receipts)-1].Kind != "supervisor-closed" {
		t.Fatal("missing terminal supervisor receipt")
	}
}

var errTestPublication = errors.New("fixture refused first child publication")

type failChildWrite struct {
	*state.Store
	attempted state.Instance
	address   string
}

func (fault *failChildWrite) Save(snapshot state.Snapshot) error {
	record := snapshot.Receipts[len(snapshot.Receipts)-1]
	if record.Kind == "child-started" {
		fault.attempted = snapshot.Instances[record.Service]
		lease, _ := snapshot.Lease(record.Lease)
		fault.address = lease.Address
		return errTestPublication
	}
	return fault.Store.Save(snapshot)
}

func TestStartGateRollsBackWhenFirstPublicationFails(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	journal := &failChildWrite{Store: store}
	manifest := testManifest(t)
	super, err := Start(context.Background(), journal, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	complete := make(chan error, 1)
	go func() { complete <- super.Wait() }()
	select {
	case err := <-complete:
		if !errors.Is(err, errTestPublication) {
			t.Fatalf("supervisor exit: %v", err)
		}
	case <-time.After(5 * time.Second):
		super.Close()
		t.Fatal("wait for publication rollback timed out")
	}
	if journal.attempted.Identity == nil || journal.address == "" {
		t.Fatal("fault did not reach a real child birth and listener")
	}
	inspector, err := runtime.LinuxInspector()
	if err != nil {
		t.Fatal(err)
	}
	if active, err := inspector.Matches(*journal.attempted.Identity); err != nil || active {
		t.Fatalf("unpublished child still present: pid=%d active=%t, %v", journal.attempted.Identity.PID, active, err)
	}
	listener, err := net.Listen("tcp4", journal.address)
	if err != nil {
		t.Fatal(fmt.Errorf("unpublished listener was not returned: %w", err))
	}
	listener.Close()
	raw, err := state.Read(dir)
	if err != nil || len(raw.Instances) > 0 || len(raw.Leases) > 0 || raw.LastGeneration > 0 {
		t.Fatalf("unexpected v1 publication: %d, %d, %d, %v", len(raw.Instances), len(raw.Leases), raw.LastGeneration, err)
	}
	t.Logf("refused v1 write rolled back actual pid=%d and endpoint=%s", journal.attempted.Identity.PID, journal.address)
}
