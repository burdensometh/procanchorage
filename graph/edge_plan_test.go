package graph

import (
	"reflect"
	"testing"
)

func pcEdgeService(after ...string) Service {
	return Service{Command: []string{"/bin/true"}, After: after}
}

func TestEdgeRemovalOnlyClassification(t *testing.T) {
	before := pcEdgeService("a", "b", "c")
	cases := []struct {
		name    string
		after   Service
		removal bool
	}{
		{"two edges removed", pcEdgeService("a"), true},
		{"one edge removed", pcEdgeService("a", "b"), true},
		{"same edges", pcEdgeService("a", "b", "c"), false},
		{"edge added", pcEdgeService("a", "b", "c", "d"), false},
		{"edge reassigned", pcEdgeService("a", "b", "d"), false},
		{"command changed alongside edge removal", func() Service {
			s := pcEdgeService("a")
			s.Command = []string{"/bin/false"}
			return s
		}(), false},
		{"probe changed alongside edge removal", func() Service {
			s := pcEdgeService("a")
			s.Probe = Probe{Path: "/health"}
			return s
		}(), false},
		{"env changed alongside edge removal", func() Service {
			s := pcEdgeService("a")
			s.Env = map[string]string{"MODE": "x"}
			return s
		}(), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := EdgeRemovalOnly(before, tc.after); got != tc.removal {
				t.Fatalf("EdgeRemovalOnly = %v, want %v", got, tc.removal)
			}
		})
	}
}

func TestCompareEdgeDeletionRevisionRetainsOwners(t *testing.T) {
	oldManifest := Manifest{Version: 1, Revision: 1, Services: map[string]Service{
		"old":    pcEdgeService(),
		"keep":   pcEdgeService(),
		"link":   pcEdgeService("old"),
		"gate":   pcEdgeService(),
		"waiter": pcEdgeService("gate"),
	}}
	old, err := Build(oldManifest)
	if err != nil {
		t.Fatal(err)
	}
	nextManifest := Manifest{Version: 1, Revision: 2, Services: map[string]Service{
		"old":    pcEdgeService(),
		"keep":   pcEdgeService(),
		"link":   pcEdgeService(),
		"gate":   pcEdgeService(),
		"waiter": pcEdgeService(),
	}}
	next, err := Build(nextManifest)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Compare(old, next)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(plan.Retain, []string{"link", "waiter"}) {
		t.Fatalf("Retain = %v", plan.Retain)
	}
	if len(plan.Changed) != 0 || len(plan.Stop) != 0 || len(plan.Remove) != 0 || len(plan.Add) != 0 {
		t.Fatalf("edge-only deletion must not change/stop anything: %+v", plan)
	}
	if !reflect.DeepEqual(plan.Release, []string{"link", "waiter"}) {
		// Release follows next topology order; only retained owners are eligible.
		t.Fatalf("Release = %v", plan.Release)
	}
}

func TestCompareMixedEdgeDeletionAndCommandChangeKeepsRestartRules(t *testing.T) {
	// link removes its edge to extra (edge-only retention candidate), while
	// its upstream base changes command (a real change). The old-graph
	// closure of the changed base sweeps link and link's consumer grand into
	// the ordinary stop/restart convergence.
	oldManifest := Manifest{Version: 1, Revision: 1, Services: map[string]Service{
		"base":  pcEdgeService(),
		"extra": pcEdgeService(),
		"link":  pcEdgeService("base", "extra"),
		"grand": pcEdgeService("link"),
	}}
	old, err := Build(oldManifest)
	if err != nil {
		t.Fatal(err)
	}
	nextManifest := Manifest{Version: 1, Revision: 2, Services: map[string]Service{
		"base": func() Service {
			s := pcEdgeService()
			s.Command = []string{"/bin/false"}
			return s
		}(),
		"extra": pcEdgeService(),
		"link":  pcEdgeService("base"),
		"grand": pcEdgeService("link"),
	}}
	next, err := Build(nextManifest)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Compare(old, next)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(plan.Retain, []string{"link"}) {
		t.Fatalf("Retain = %v, want [link]", plan.Retain)
	}
	if !reflect.DeepEqual(plan.Changed, []string{"base"}) {
		t.Fatalf("Changed = %v, want [base]", plan.Changed)
	}
	if !reflect.DeepEqual(plan.Stop, []string{"grand", "link", "base"}) {
		t.Fatalf("Stop = %v, want [grand link base]", plan.Stop)
	}
}

func TestCompareEdgeRemovalOnUpstreamDoesNotStopUnchangedConsumer(t *testing.T) {
	// The edge owner is the upstream link itself: deleting link->root must not
	// drag link's unchanged consumer child into the stop set.
	oldManifest := Manifest{Version: 1, Revision: 1, Services: map[string]Service{
		"root":  pcEdgeService(),
		"link":  pcEdgeService("root"),
		"child": pcEdgeService("link"),
	}}
	old, err := Build(oldManifest)
	if err != nil {
		t.Fatal(err)
	}
	nextManifest := Manifest{Version: 1, Revision: 2, Services: map[string]Service{
		"root":  pcEdgeService(),
		"link":  pcEdgeService(),
		"child": pcEdgeService("link"),
	}}
	next, err := Build(nextManifest)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Compare(old, next)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(plan.Retain, []string{"link"}) {
		t.Fatalf("Retain = %v", plan.Retain)
	}
	if len(plan.Changed) != 0 || len(plan.Stop) != 0 {
		t.Fatalf("edge deletion must not stop link or its unchanged consumer: %+v", plan)
	}
}
