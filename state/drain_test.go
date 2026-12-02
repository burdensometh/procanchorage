package state

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"procanchorage/graph"
)

func drainTestManifest(t *testing.T, names ...string) graph.Manifest {
	t.Helper()
	services := make(map[string]graph.Service, len(names))
	for _, name := range names {
		services[name] = graph.Service{Command: []string{"/bin/true"}}
	}
	manifest, err := graph.Normalize(graph.Manifest{Version: 1, Revision: 1, Services: services})
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestDrainIntentRoundTripAndValidation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	writer, err := OpenWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	at := time.Now().UTC()
	model := writer.Snapshot()
	model.SetManifest(drainTestManifest(t, "a", "b"))
	model.Drain = &DrainIntent{
		At: at, Revision: 1, Scope: []string{"a", "b"},
		Protected: []ProtectedService{{Service: "b", Reason: `still serving active consumer "c" outside the drain scope`}},
	}
	if err := writer.Save(model); err != nil {
		t.Fatal(err)
	}
	back, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if back.Drain == nil || !slices.Equal(back.Drain.Scope, []string{"a", "b"}) ||
		len(back.Drain.Protected) != 1 || back.Drain.Protected[0].Service != "b" {
		t.Fatalf("drain intent did not round trip: %+v", back.Drain)
	}
	if !back.DrainStopped("a") || back.DrainStopped("b") || back.DrainStopped("c") {
		t.Fatalf("unexpected drain stop outcome for %+v", back.Drain)
	}
	if reason, held := back.Drain.Protection("b"); !held || reason == "" {
		t.Fatalf("missing protection reason for b: %q", reason)
	}

	for name, intent := range map[string]*DrainIntent{
		"empty scope":        {At: at, Revision: 1},
		"unsorted scope":     {At: at, Revision: 1, Scope: []string{"b", "a"}},
		"unknown service":    {At: at, Revision: 1, Scope: []string{"a", "c"}},
		"zero revision":      {At: at, Revision: 0, Scope: []string{"a"}},
		"future revision":    {At: at, Revision: 2, Scope: []string{"a"}},
		"missing reason":     {At: at, Revision: 1, Scope: []string{"a"}, Protected: []ProtectedService{{Service: "a"}}},
		"protection outside": {At: at, Revision: 1, Scope: []string{"a"}, Protected: []ProtectedService{{Service: "b", Reason: "held"}}},
	} {
		bad := back.Clone()
		bad.Drain = intent
		if err := writer.Save(bad); err == nil {
			t.Fatalf("accepted invalid drain intent (%s): %+v", name, intent)
		}
	}
	again, err := Read(dir)
	if err != nil || again.Drain == nil || len(again.Drain.Scope) != 2 {
		t.Fatalf("rejected intents changed the persisted state: %+v, %v", again.Drain, err)
	}
}

func TestDrainIntentPrunedWithManifestAndLifted(t *testing.T) {
	at := time.Now().UTC()
	model := Empty()
	model.SetManifest(drainTestManifest(t, "a", "b"))
	model.Drain = &DrainIntent{
		At: at, Revision: 1, Scope: []string{"a", "b"},
		Protected: []ProtectedService{{Service: "b", Reason: "held"}},
	}
	smaller := drainTestManifest(t, "a")
	smaller.Revision = 2
	model.SetManifest(smaller)
	if model.Drain == nil || !slices.Equal(model.Drain.Scope, []string{"a"}) || len(model.Drain.Protected) != 0 {
		t.Fatalf("manifest pruning kept stale drain entries: %+v", model.Drain)
	}
	if err := model.Validate(); err != nil {
		t.Fatal(err)
	}
	model.LiftDrain("a")
	if model.Drain != nil {
		t.Fatalf("lifting the last scoped service kept the intent: %+v", model.Drain)
	}
	if err := model.Validate(); err != nil {
		t.Fatal(err)
	}

	model.Drain = &DrainIntent{At: at, Revision: 2, Scope: []string{"a"}}
	empty := drainTestManifest(t, "c")
	empty.Revision = 3
	model.SetManifest(empty)
	if model.Drain != nil {
		t.Fatalf("manifest without scoped services kept the intent: %+v", model.Drain)
	}
}

func TestDrainIntentRequiresManifest(t *testing.T) {
	model := Empty()
	model.Drain = &DrainIntent{At: time.Now().UTC(), Revision: 1, Scope: []string{"a"}}
	if err := model.Validate(); err == nil {
		t.Fatal("accepted a drain intent without a launch manifest")
	}
}
