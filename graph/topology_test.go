package graph

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func unitService(deps ...string) Service {
	return Service{Command: []string{"/bin/true"}, After: deps}
}

func TestTopologyAndPlan(t *testing.T) {
	manifest := Manifest{Version: 1, Revision: 2, Services: map[string]Service{
		"root": unitService(), "leaf": unitService("mid"), "mid": unitService("root"), "side": unitService(),
	}}
	old, err := Build(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if got := old.Waves(); !reflect.DeepEqual(got, [][]string{{"root", "side"}, {"mid"}, {"leaf"}}) {
		t.Fatalf("waves = %v", got)
	}
	if blockers := old.Blockers("mid", func(string) bool { return false }); !reflect.DeepEqual(blockers, []string{"root"}) {
		t.Fatalf("blockers = %v", blockers)
	}

	manifest.Revision = 3
	manifest.Services["root"] = Service{Command: []string{"/bin/false"}}
	next, err := Build(manifest)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Compare(old, next)
	if err != nil || !reflect.DeepEqual(plan.Stop, []string{"leaf", "mid", "root"}) {
		t.Fatalf("plan = %+v, error = %v", plan, err)
	}
	if _, err := Compare(next, old); err == nil {
		t.Fatal("stale revision accepted")
	}
}

func TestInvalidTopologyIdentifiesBrokenContract(t *testing.T) {
	manifest := Manifest{Version: 1, Revision: 1, Services: map[string]Service{
		"a": unitService("b"), "b": unitService("a"),
	}}
	_, err := Build(manifest)
	var cycle *CycleError
	if !errors.As(err, &cycle) || !reflect.DeepEqual(cycle.Path, []string{"a", "b", "a"}) {
		t.Fatalf("cycle = %v", err)
	}
	delete(manifest.Services, "b")
	_, err = Build(manifest)
	var missing *MissingDependencyError
	if !errors.As(err, &missing) || missing.Service != "a" || missing.Dependency != "b" {
		t.Fatalf("missing = %v", err)
	}
}

func TestManifestNormalizesAndRejectsInvalidInput(t *testing.T) {
	input := `{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"]}}}`
	got, err := Decode(strings.NewReader(input))
	if err != nil || got.Services["a"].Listen != "127.0.0.1:0" || got.Services["a"].Probe.Path != "/ready" {
		t.Fatalf("decode = %+v, error = %v", got, err)
	}
	for _, raw := range []string{
		input + " null",
		strings.ReplaceAll(input, "/bin/true", "true"),
		strings.ReplaceAll(input, "/bin/true", "/bin/../bin/true"),
		strings.ReplaceAll(input, "/bin/true\"]", "/bin/true\"],\"listen\":\"0.0.0.0:80\""),
		strings.ReplaceAll(input, "/bin/true\"]", "/bin/true\"],\"typo\":true"),
	} {
		if _, err := Decode(strings.NewReader(raw)); err == nil {
			t.Errorf("invalid manifest accepted: %s", raw)
		}
	}
}

func BenchmarkBuildAndCompareWideGraph(b *testing.B) {
	old := Manifest{Version: 1, Revision: 1, Services: make(map[string]Service)}
	for i := range 64 {
		root := fmt.Sprintf("root-%03d", i)
		old.Services[root] = unitService()
		old.Services[fmt.Sprintf("leaf-%03d", i)] = unitService(root)
	}
	before, err := Build(old)
	if err != nil {
		b.Fatal(err)
	}
	old.Services["leaf-001"] = unitService("root-002")
	old.Revision++
	for b.Loop() {
		after, err := Build(old)
		if err != nil {
			b.Fatal(err)
		}
		plan, err := Compare(before, after)
		if err != nil || len(plan.Changed) != 1 {
			b.Fatalf("compare = %+v, %v", plan, err)
		}
	}
}

func TestPreviewCredentialBindsBothManifests(t *testing.T) {
	base := Manifest{Version: 1, Revision: 1, Services: map[string]Service{"a": unitService()}}
	old, err := Build(base)
	if err != nil {
		t.Fatal(err)
	}
	base.Revision = 2
	next, err := Build(base)
	if err != nil {
		t.Fatal(err)
	}
	credential := PreviewCredential(old, next)
	if !ValidPreview(credential) {
		t.Fatalf("credential = %q", credential)
	}
	if again := PreviewCredential(old, next); again != credential {
		t.Fatalf("credential is not deterministic: %q, %q", credential, again)
	}
	// Changing the target contents at the same revision must change it.
	base.Services["a"] = Service{Command: []string{"/bin/false"}}
	changed, err := Build(base)
	if err != nil {
		t.Fatal(err)
	}
	if other := PreviewCredential(old, changed); other == credential {
		t.Fatal("credential ignores target contents")
	}
	// Changing the current manifest must change it too.
	base.Revision = 1
	base.Services["a"] = unitService()
	otherBase := Manifest{Version: 1, Revision: 3, Services: map[string]Service{"a": unitService()}}
	otherOld, err := Build(otherBase)
	if err != nil {
		t.Fatal(err)
	}
	if other := PreviewCredential(otherOld, next); other == credential {
		t.Fatal("credential ignores current manifest")
	}
	for _, raw := range []string{"", "xyz", "ABCDEF", credential + "0"} {
		if ValidPreview(raw) {
			t.Fatalf("validated malformed credential %q", raw)
		}
	}
}
