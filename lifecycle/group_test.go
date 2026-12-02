package lifecycle

import (
	"context"
	"encoding/json"
	"io"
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

// TestManagedGroupProcess is the child half of the grouped integration tests.
// It serves every inherited endpoint so the parent can prove each one is real.
func TestManagedGroupProcess(t *testing.T) {
	if os.Getenv("CONTROLLED_GROUP_CHILD") != "true" {
		return
	}
	child, err := runtime.AcceptInherited()
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(runtime.PIDHeader, strconv.Itoa(os.Getpid()))
		w.Header().Set(runtime.GenerationHeader, strconv.FormatUint(child.Generation, 10))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/endpoint", func(w http.ResponseWriter, r *http.Request) {
		local, _ := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
		name := ""
		for _, endpoint := range child.Endpoints {
			if local != nil && local.String() == endpoint.Address {
				name = endpoint.Name
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"endpoint": name, "group": child.Group})
	})
	done := make(chan error, len(child.Endpoints))
	for _, endpoint := range child.Endpoints {
		server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
		listener := endpoint.Listener
		go func() { done <- server.Serve(listener) }()
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func groupedManifest(t *testing.T, primary string, extra ...graph.Endpoint) graph.Manifest {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	endpoints := append([]graph.Endpoint{{Name: "primary", Listen: primary}}, extra...)
	service := graph.Service{
		Command: []string{program, "-test.run=^TestManagedGroupProcess$"},
		Env:     map[string]string{"CONTROLLED_GROUP_CHILD": "true"},
		Probe:   graph.Probe{EveryMS: 30, TimeoutMS: 80, StartupMS: 2000},
		Listen:  primary,
		ListenGroup: &graph.ListenGroup{
			Name:      "web",
			Endpoints: endpoints,
		},
	}
	// Listen must equal the first endpoint's address; normalizeService enforces
	// this, so keep the explicit field in sync with the primary endpoint.
	service.Listen = endpoints[0].Listen
	return graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{"grouped": service}}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	return address
}

func httpGet(t *testing.T, address, path string) map[string]any {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	response, err := client.Get("http://" + address + path)
	if err != nil {
		t.Fatalf("GET %s%s: %v", address, path, err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode %s%s: %v (%s)", address, path, err, body)
	}
	return decoded
}

func TestGroupedServiceServesEveryEndpointAndPublishesDistinctFacts(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := groupedManifest(t, "127.0.0.1:0",
		graph.Endpoint{Name: "admin", Listen: "127.0.0.1:0"},
		graph.Endpoint{Name: "metrics", Listen: "127.0.0.1:0"},
	)
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	view := awaitView(t, super, func(view View) bool {
		for _, service := range view.Services {
			return service.Phase == "ready" && service.Endpoint != ""
		}
		return false
	})
	if view.Services[0].Endpoint == "" {
		t.Fatal("primary endpoint not exposed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	page, err := super.Listeners(ctx, state.ListenerQuery{Service: "grouped"})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Leases) != 3 {
		t.Fatalf("live leases = %d, want 3: %+v", len(page.Leases), page.Leases)
	}
	// The child serves each endpoint and reports which one received the probe.
	for _, lease := range page.Leases {
		response := httpGet(t, lease.Address, "/endpoint")
		if response["endpoint"] != lease.Endpoint || response["group"] != "web" {
			t.Errorf("endpoint %s reported %v", lease.Address, response)
		}
	}
	if !page.Leases[0].Primary || page.Leases[0].Endpoint != "primary" {
		t.Errorf("first lease is not the primary endpoint: %+v", page.Leases[0])
	}
	if page.Leases[1].Primary || page.Leases[1].Endpoint != "admin" {
		t.Errorf("second lease is not admin: %+v", page.Leases[1])
	}

	instance, _ := super.Snapshot(ctx)
	record := instance.Instances["grouped"]
	if len(record.Leases) != 3 || record.Lease != page.Leases[0].ID {
		t.Fatalf("instance lease list = %v, primary = %d", record.Leases, record.Lease)
	}

	// Cold reopen the persisted document without a running supervisor.
	snapshot, err := state.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	report, present := state.Inspect(snapshot, "grouped", 0, time.Now())
	if !present || len(report.View.Endpoints) != 3 {
		t.Fatalf("cold reopen endpoints = %+v, present=%t", report.View.Endpoints, present)
	}
	names := map[string]bool{}
	for _, endpoint := range report.View.Endpoints {
		names[endpoint.Name] = true
		if endpoint.Group != "web" {
			t.Errorf("endpoint %q lacks group identity: %+v", endpoint.Name, endpoint)
		}
	}
	for _, want := range []string{"primary", "admin", "metrics"} {
		if !names[want] {
			t.Errorf("missing endpoint %q after reopen", want)
		}
	}
	found := false
	for _, receipt := range snapshot.Receipts {
		if receipt.Kind == "child-started" && len(receipt.Endpoints) == 3 {
			found = true
		}
	}
	if !found {
		t.Fatal("child-started receipt does not retain the group's endpoints")
	}
}

func TestGroupedBindFailureRollsBackAndReportsNothingActive(t *testing.T) {
	// Reserve one endpoint of the group so its bind deterministically fails.
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	blocked := occupied.Addr().String()
	primary := freeAddress(t)

	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := groupedManifest(t, primary,
		graph.Endpoint{Name: "admin", Listen: blocked},
	)
	manifest.Services["grouped"] = func() graph.Service {
		service := manifest.Services["grouped"]
		service.Restart.Mode = "never"
		return service
	}()
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()

	view := awaitView(t, super, func(view View) bool {
		for _, service := range view.Services {
			return service.Instance != nil && !service.Instance.Phase.Active()
		}
		return false
	})
	service := view.Services[0]
	if service.Phase == "ready" || service.Endpoint != "" {
		t.Fatalf("failed group reported an active endpoint: %+v", service)
	}
	if service.Instance.Lease != 0 || len(service.Instance.Leases) != 0 {
		t.Fatalf("failed group retained a lease: %+v", service.Instance)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	page, err := super.Listeners(ctx, state.ListenerQuery{Service: "grouped", Retired: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Leases) != 0 {
		t.Fatalf("failed group published listeners: %+v", page.Leases)
	}
	// The primary endpoint acquired before the failure must have been released.
	listener, err := net.Listen("tcp4", primary)
	if err != nil {
		t.Fatalf("primary endpoint was not released after group rollback: %v", err)
	}
	listener.Close()
}

// deadIdentity returns a Linux identity that is not currently live, used to
// stand in for a child that vanished with an ungraceful supervisor exit.
func deadIdentity(t *testing.T) state.Identity {
	t.Helper()
	inspector, err := runtime.LinuxInspector()
	if err != nil {
		t.Fatal(err)
	}
	observation, err := inspector.Read(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	dead := observation.Identity
	dead.StartTicks++
	return dead
}

func TestColdReopenRetiresEveryGroupEndpoint(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	manifest := groupedManifest(t, "127.0.0.1:0", graph.Endpoint{Name: "admin", Listen: "127.0.0.1:0"})
	at := time.Now().UTC()
	record := state.Instance{
		Service: "grouped", Generation: 1, Revision: 1, StartedAt: at, Phase: state.Ready,
		Lease: 1, Leases: []uint64{1, 2}, Identity: pointer(deadIdentity(t)),
		ReadyAt: state.Time(at), Health: &state.Health{At: at, Code: "ready"},
		Endpoints: []state.ReceiptEndpoint{
			{Name: "primary", Lease: 1, Address: "127.0.0.1:7100", Primary: true},
			{Name: "admin", Lease: 2, Address: "127.0.0.1:7101"},
		},
	}
	snapshot := store.Snapshot()
	m, err := graph.Normalize(manifest)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.SetManifest(m)
	snapshot.LastGeneration, snapshot.LastLease = 1, 2
	snapshot.AddLease(state.Lease{ID: 1, Service: "grouped", Generation: 1, Address: "127.0.0.1:7100", GrantedAt: at, Endpoint: "primary", Group: "web", Primary: true})
	snapshot.AddLease(state.Lease{ID: 2, Service: "grouped", Generation: 1, Address: "127.0.0.1:7101", GrantedAt: at, Endpoint: "admin", Group: "web"})
	snapshot.Record("child-started", at, record)
	if err := store.Save(snapshot); err != nil {
		t.Fatal(err)
	}
	store.Close()

	// Reopen with no running child; recovery must retire and release the whole
	// group before a replacement generation starts.
	reopened, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	super, err := Start(context.Background(), reopened, nil, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	view := awaitView(t, super, allReady)
	if view.Services[0].Endpoint == "" {
		t.Fatal("replacement generation has no primary endpoint")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	page, err := super.Listeners(ctx, state.ListenerQuery{Service: "grouped", Retired: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Leases) != 2+2 {
		t.Fatalf("leases after recovery = %d, want 4: %+v", len(page.Leases), page.Leases)
	}
	for _, lease := range page.Leases[:2] {
		if lease.RetiredAt == nil {
			t.Errorf("prior group lease %d was not retired", lease.ID)
		}
	}
	for _, lease := range page.Leases[2:] {
		if lease.RetiredAt != nil || !lease.Primary && lease.Endpoint == "" {
			t.Errorf("replacement lease is not live: %+v", lease)
		}
	}
}

func pointer[T any](value T) *T { return &value }

func TestSingleEndpointGroupKeepsGroupIdentity(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manifest := groupedManifest(t, "127.0.0.1:0")
	super, err := Start(context.Background(), store, &manifest, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	awaitView(t, super, allReady)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	page, err := super.Listeners(ctx, state.ListenerQuery{Service: "grouped"})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Leases) != 1 {
		t.Fatalf("leases = %+v", page.Leases)
	}
	lease := page.Leases[0]
	if lease.Group != "web" || lease.Endpoint != "primary" || !lease.Primary {
		t.Fatalf("single-endpoint group lost its identity: %+v", lease)
	}
}
