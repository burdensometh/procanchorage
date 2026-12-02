package lifecycle

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"procanchorage/graph"
	"procanchorage/runtime"
	"procanchorage/state"
)

// TestPCEdgeScenarioChild is the in-process fixture child used by the
// PC-edge revision scenario tests. It acts as a managed service when
// PC_EDGE_CHILD=true in its environment.
func TestPCEdgeScenarioChild(t *testing.T) {
	if os.Getenv("PC_EDGE_CHILD") != "true" {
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
		if os.Getenv("PC_EDGE_MODE") == "refuse" {
			http.Error(w, "pc-edge scenario refusing readiness", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{Handler: mux}
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(child.Listener) }()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(stop)
	select {
	case <-stop:
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	case err := <-serveErr:
		if err != nil && err != http.ErrServerClosed {
			t.Fatal(err)
		}
	}
}

func pcEdgeFixtureService(program string, mode string, after ...string) graph.Service {
	return graph.Service{
		Command: []string{program, "-test.run=^TestPCEdgeScenarioChild$"},
		Env: map[string]string{
			"PC_EDGE_CHILD": "true",
			"PC_EDGE_MODE":  mode,
		},
		After: after,
		Probe: graph.Probe{EveryMS: 100, TimeoutMS: 120, StartupMS: 2000},
	}
}

func pcEdgeManifest(revision uint64, linkAfter, waiterAfter []string, gateMode string) graph.Manifest {
	program, err := os.Executable()
	if err != nil {
		panic(err)
	}
	gate := pcEdgeFixtureService(program, gateMode)
	gate.Probe = graph.Probe{EveryMS: 40, TimeoutMS: 100, StartupMS: 450}
	gate.Restart = graph.Restart{Mode: "never"}
	return graph.Manifest{Version: 1, Revision: revision, Services: map[string]graph.Service{
		"old":    pcEdgeFixtureService(program, "ready"),
		"keep":   pcEdgeFixtureService(program, "ready"),
		"link":   pcEdgeFixtureService(program, "ready", linkAfter...),
		"gate":   gate,
		"waiter": pcEdgeFixtureService(program, "ready", waiterAfter...),
	}}
}

func pcEdgeServiceView(view View, name string) ServiceView {
	for _, service := range view.Services {
		if service.Name == name {
			return service
		}
	}
	return ServiceView{}
}

func pcCheckReceiptRevision(t *testing.T, snap state.Snapshot, service string, generation uint64, kind string, wantRevision uint64) {
	t.Helper()
	found := false
	for _, receipt := range snap.Receipts {
		if receipt.Service != service || receipt.Generation != generation || receipt.Kind != kind {
			continue
		}
		found = true
		if receipt.Revision != wantRevision {
			t.Fatalf("receipt %s %s gen=%d revision=%d, want %d (receipt seq %d)",
				service, kind, generation, receipt.Revision, wantRevision, receipt.Seq)
		}
	}
	if !found {
		t.Fatalf("missing receipt %s %s gen=%d in retained history (first=%d last=%d)",
			service, kind, generation, snap.Receipts[0].Seq, snap.LastSequence)
	}
}

func pcAwaitTopologyRevision(t *testing.T, super *Supervisor, revision uint64) TopologyView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		topo, err := super.Topology(ctx)
		if err == nil && topo.Revision == revision {
			return topo
		}
		select {
		case <-ctx.Done():
			topo, _ := super.Topology(context.Background())
			t.Fatalf("topology did not reach revision %d: %+v", revision, topo)
		case <-ticker.C:
		}
	}
}

// TestPCEdgeDeletionOnlyRevisionScenario exercises the full requirement:
// an edge-only deletion revision releases a blocked service, preserves ready
// identities, keeps them running when the old dependency is stopped, restores
// the new topology on reopen, and keeps receipt revision provenance.
func TestPCEdgeDeletionOnlyRevisionScenario(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	manifest1 := pcEdgeManifest(1, []string{"old"}, []string{"gate"}, "refuse")
	super, err := Start(ctx, store, &manifest1, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()

	// Initial topology: old/keep/link converge ready; gate never becomes ready
	// (refuses, restart=never -> halted); waiter is blocked by the gate edge.
	readyNames := map[string]bool{"old": true, "keep": true, "link": true}
	view1 := awaitView(t, super, func(view View) bool {
		for name := range readyNames {
			svc := pcEdgeServiceView(view, name)
			if svc.Phase != "ready" || svc.Endpoint == "" || svc.Instance == nil || svc.Instance.Identity == nil {
				return false
			}
		}
		waiter := pcEdgeServiceView(view, "waiter")
		return waiter.Phase == "blocked" && len(waiter.BlockedBy) == 1 && waiter.BlockedBy[0] == "gate"
	})

	before := map[string]state.Instance{}
	for _, name := range []string{"old", "keep", "link"} {
		svc := pcEdgeServiceView(view1, name)
		before[name] = *svc.Instance
		if before[name].Revision != 1 {
			t.Fatalf("initial %s revision = %d, want 1", name, before[name].Revision)
		}
		t.Logf("before apply %s gen=%d pid=%d endpoint=%s", name,
			before[name].Generation, before[name].Identity.PID, svc.Endpoint)
	}
	linkPID := before["link"].Identity.PID
	linkEndpoint := pcEdgeServiceView(view1, "link").Endpoint
	linkGen := before["link"].Generation
	oldGen := before["old"].Generation

	// Revision 2 deletes ONLY dependency edges: link no longer after old,
	// waiter no longer after gate. Every service declaration otherwise equal.
	manifest2 := pcEdgeManifest(2, nil, nil, "refuse")
	plan, err := super.Plan(ctx, manifest2)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("edge-deletion plan: %+v", plan)
	if len(plan.Add) != 0 || len(plan.Remove) != 0 || len(plan.Changed) != 0 {
		t.Fatalf("edge-only deletion produced add/remove/changed: %+v", plan)
	}
	if len(plan.Stop) != 0 {
		t.Fatalf("edge-only deletion must not stop services, plan.Stop=%v", plan.Stop)
	}
	if got := plan.Retain; len(got) != 2 || got[0] != "link" || got[1] != "waiter" {
		t.Fatalf("plan.Retain = %v, want [link waiter]", got)
	}
	applied, err := super.Apply(ctx, manifest2)
	if err != nil {
		t.Fatal(err)
	}
	if len(applied.Stop) != 0 {
		t.Fatalf("apply stopped services for edge-only deletion: %v", applied.Stop)
	}

	// The blocked waiter is released and reaches ready under revision 2.
	view2 := awaitView(t, super, func(view View) bool {
		waiter := pcEdgeServiceView(view, "waiter")
		return view.Revision == 2 && waiter.Phase == "ready" && waiter.Endpoint != "" &&
			waiter.Instance != nil && waiter.Instance.Revision == 2
	})
	waiter := pcEdgeServiceView(view2, "waiter")
	waiterPID := waiter.Instance.Identity.PID
	t.Logf("waiter released gen=%d pid=%d endpoint=%s",
		waiter.Instance.Generation, waiterPID, waiter.Endpoint)

	// The already-ready link (edge owner) and the unchanged keep/old retain
	// their original generation, PID and listening endpoint.
	for _, name := range []string{"old", "keep", "link"} {
		svc := pcEdgeServiceView(view2, name)
		if svc.Phase != "ready" || svc.Endpoint == "" {
			t.Fatalf("%s not ready after apply: %+v", name, svc)
		}
		if svc.Instance.Generation != before[name].Generation {
			t.Fatalf("%s generation changed %d -> %d for edge-only deletion",
				name, before[name].Generation, svc.Instance.Generation)
		}
		if svc.Instance.Identity.PID != before[name].Identity.PID {
			t.Fatalf("%s PID changed %d -> %d", name, before[name].Identity.PID, svc.Instance.Identity.PID)
		}
		if svc.Endpoint != pcEdgeServiceView(view1, name).Endpoint {
			t.Fatalf("%s listener endpoint changed %s -> %s", name,
				pcEdgeServiceView(view1, name).Endpoint, svc.Endpoint)
		}
		if svc.Instance.Revision != 1 {
			t.Fatalf("retained %s instance revision = %d, want original launch revision 1", name, svc.Instance.Revision)
		}
	}

	// Now stop the old dependency that became unrelated in the new graph.
	paused, err := super.Pause(ctx, "old")
	if err != nil {
		t.Fatal(err)
	}
	if len(paused.Affected) != 1 || paused.Affected[0] != "old" {
		t.Fatalf("pause old affected = %v, want only [old] under new topology", paused.Affected)
	}
	awaitView(t, super, func(view View) bool {
		old := pcEdgeServiceView(view, "old")
		return old.Phase == "paused" || (old.Instance != nil && !old.Instance.Phase.Active())
	})

	// Give cascade/drain several ticks and prove the retained processes keep
	// running with the exact same PIDs and endpoints under the new graph.
	expectedPID := map[string]int{
		"old": before["old"].Identity.PID, "keep": before["keep"].Identity.PID,
		"link": linkPID, "waiter": waiterPID,
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		view, err := super.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"link", "keep", "waiter"} {
			svc := pcEdgeServiceView(view, name)
			if svc.Phase != "ready" || svc.Endpoint == "" || svc.Instance == nil ||
				svc.Instance.Identity == nil || svc.Instance.Identity.PID != expectedPID[name] {
				t.Fatalf("retained %s disturbed after stopping old: %+v", name, svc)
			}
		}
		linkView := pcEdgeServiceView(view, "link")
		if linkView.Instance.Generation != linkGen || linkView.Endpoint != linkEndpoint {
			t.Fatalf("link identity changed after old stopped: gen=%d endpoint=%s",
				linkView.Instance.Generation, linkView.Endpoint)
		}
		obs, err := super.Process(ctx, "link")
		if err != nil || obs.Identity.PID != linkPID || !obs.Alive() {
			t.Fatalf("link process no longer the retained birth: %+v, %v", obs, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Historical receipts stay attributed to the original launch revision.
	snap2, err := super.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pcCheckReceiptRevision(t, snap2, "link", linkGen, "child-started", 1)
	pcCheckReceiptRevision(t, snap2, "old", oldGen, "child-started", 1)
	pcCheckReceiptRevision(t, snap2, "old", oldGen, "child-exited", 1)
	if inst := snap2.Instances["old"]; inst.Revision != 1 || inst.Phase != state.Exited {
		t.Fatalf("old record after pause = %+v, want revision 1 exited", inst)
	}
	if inst := snap2.Instances["link"]; inst.Revision != 1 || inst.Generation != linkGen {
		t.Fatalf("link record was rewritten: %+v", inst)
	}

	// Clean shutdown, then reopen the same state directory with no manifest:
	// the persisted new topology must be restored.
	if err := super.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	finalDisk, err := state.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if finalDisk.Manifest == nil || finalDisk.Manifest.Revision != 2 {
		t.Fatalf("persisted manifest revision = %+v", finalDisk.Manifest)
	}
	if after := finalDisk.Manifest.Services["link"].After; len(after) != 0 {
		t.Fatalf("persisted link after = %v, want empty", after)
	}
	if after := finalDisk.Manifest.Services["waiter"].After; len(after) != 0 {
		t.Fatalf("persisted waiter after = %v, want empty", after)
	}
	pcCheckReceiptRevision(t, finalDisk, "link", linkGen, "child-exited", 1)

	store2, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	super2, err := Start(context.Background(), store2, nil, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super2.Close()

	topo := pcAwaitTopologyRevision(t, super2, 2)
	for _, edge := range topo.Edges {
		if (edge.Service == "link" && edge.Dependency == "old") ||
			(edge.Service == "waiter" && edge.Dependency == "gate") {
			t.Fatalf("reopened topology still contains deleted edge: %+v", edge)
		}
	}
	view3 := awaitView(t, super2, func(view View) bool {
		for _, name := range []string{"link", "keep", "waiter"} {
			svc := pcEdgeServiceView(view, name)
			if svc.Phase != "ready" || svc.Instance == nil || svc.Instance.Revision != 2 {
				return false
			}
		}
		return true
	})
	for _, name := range []string{"link", "keep"} {
		svc := pcEdgeServiceView(view3, name)
		if svc.Instance.Generation <= before[name].Generation {
			t.Fatalf("%s did not start a fresh generation after reopen: %+v", name, svc.Instance)
		}
	}
	snap3, err := super2.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	linkNew := snap3.Instances["link"]
	if linkNew.Revision != 2 || linkNew.Generation == linkGen {
		t.Fatalf("post-reopen link instance = %+v, want new generation at revision 2", linkNew)
	}
	pcCheckReceiptRevision(t, snap3, "link", linkNew.Generation, "child-started", 2)
}

// TestPCEdgeExternalKillOfOldDependencyKeepsRetainedLink proves the new graph
// governs cascade when the old dependency dies outside the operator API: the
// edge-free retained link must not be stopped or restarted.
func TestPCEdgeExternalKillOfOldDependencyKeepsRetainedLink(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manifest1 := graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"old":  pcEdgeFixtureService(program, "ready"),
		"link": pcEdgeFixtureService(program, "ready", "old"),
	}}
	dir := filepath.Join(t.TempDir(), "private")
	store, err := state.OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	super, err := Start(ctx, store, &manifest1, Options{Limits: Limits{Tick: 10 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()

	view1 := awaitView(t, super, allReady)
	linkBefore := pcEdgeServiceView(view1, "link")
	linkPID := linkBefore.Instance.Identity.PID
	linkGen := linkBefore.Instance.Generation
	linkEndpoint := linkBefore.Endpoint
	oldObs, err := super.Process(ctx, "old")
	if err != nil {
		t.Fatal(err)
	}
	oldPID := oldObs.Identity.PID

	manifest2 := graph.Manifest{Version: 1, Revision: 2, Services: map[string]graph.Service{
		"old":  pcEdgeFixtureService(program, "ready"),
		"link": pcEdgeFixtureService(program, "ready"),
	}}
	if _, err := super.Apply(ctx, manifest2); err != nil {
		t.Fatal(err)
	}
	awaitView(t, super, func(view View) bool {
		link := pcEdgeServiceView(view, "link")
		return view.Revision == 2 && link.Phase == "ready" &&
			link.Instance.Generation == linkGen && link.Instance.Identity.PID == linkPID &&
			link.Endpoint == linkEndpoint
	})

	// Kill the old dependency directly; the supervisor must reap it and the
	// edge-free link must keep running under the new topology.
	if err := syscall.Kill(oldPID, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	awaitView(t, super, func(view View) bool {
		old := pcEdgeServiceView(view, "old")
		return old.Instance != nil && (old.Instance.Phase == state.Halted || !old.Instance.Phase.Active())
	})

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		view, err := super.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		link := pcEdgeServiceView(view, "link")
		if link.Phase != "ready" || link.Endpoint != linkEndpoint ||
			link.Instance.Generation != linkGen || link.Instance.Identity.PID != linkPID {
			t.Fatalf("link was disturbed by old dependency exit: %+v", link)
		}
		obs, err := super.Process(ctx, "link")
		if err != nil || obs.Identity.PID != linkPID || !obs.Alive() {
			t.Fatalf("link process identity changed: %+v %v", obs, err)
		}
		time.Sleep(40 * time.Millisecond)
	}
}
