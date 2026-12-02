package state

import (
	"path/filepath"
	"testing"
	"time"

	"procanchorage/graph"
)

func degradedSnapshot(t *testing.T, phase Phase, healthCode string) Snapshot {
	t.Helper()
	at := time.Now().UTC()
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 1, Services: map[string]graph.Service{
		"a": {Command: []string{"/bin/true"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	snap := Empty()
	snap.SetManifest(manifest)
	snap.LastGeneration = 1
	snap.AddLease(Lease{ID: 1, Service: "a", Generation: 1, Address: "127.0.0.1:1024", GrantedAt: at})
	record := Instance{
		Service: "a", Generation: 1, Revision: 1, StartedAt: at, Lease: 1, Phase: phase,
		ReadyAt:  Time(at),
		Identity: &Identity{PID: 123, StartTicks: 50, BootID: "controlled-unit-fixture"},
		Health:   &Health{At: at, Code: healthCode},
	}
	snap.Record("health-"+string(phase), at, record)
	return snap
}

func TestDegradedInstanceRoundTripsThroughWriter(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	snap := degradedSnapshot(t, Degraded, "service-refused")
	if err := snap.Validate(); err != nil {
		t.Fatalf("degraded snapshot rejected: %v", err)
	}
	if err := writer.Save(snap); err != nil {
		t.Fatalf("save degraded snapshot: %v", err)
	}
	read, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := read.Instances["a"].Phase; got != Degraded || !got.Active() {
		t.Fatalf("phase = %q, active=%t", got, got.Active())
	}
}

func TestDegradedRequiresFailureEvidence(t *testing.T) {
	snap := degradedSnapshot(t, Degraded, string(Ready))
	if err := snap.Validate(); err == nil {
		t.Fatal("degraded instance with ready health was accepted")
	}
	snap = degradedSnapshot(t, Degraded, "service-refused")
	snap.Instances["a"] = func(in Instance) Instance {
		in.ReadyAt = nil
		return in
	}(snap.Instances["a"])
	if err := snap.Validate(); err == nil {
		t.Fatal("degraded instance without readiness evidence was accepted")
	}
}

func TestReadyPhaseRequiresReadyHealth(t *testing.T) {
	snap := degradedSnapshot(t, Ready, string(Ready))
	if err := snap.Validate(); err != nil {
		t.Fatalf("ready instance with positive evidence rejected: %v", err)
	}
	snap = degradedSnapshot(t, Ready, "timeout")
	if err := snap.Validate(); err == nil {
		t.Fatal("ready instance with failing health was accepted")
	}
}
