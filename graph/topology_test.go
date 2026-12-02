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

func TestListenGroupContractAndDigestStability(t *testing.T) {
	legacy := Manifest{Version: 1, Revision: 3, Services: map[string]Service{
		"a": {Command: []string{"/bin/true"}},
	}}
	normalized, err := Normalize(legacy)
	if err != nil {
		t.Fatal(err)
	}
	legacyDigest := Digest(normalized)
	endpoints := normalized.Services["a"].ListenerEndpoints()
	if len(endpoints) != 1 || endpoints[0].Name != "primary" || normalized.Services["a"].Group() != "" {
		t.Fatalf("legacy endpoints = %+v", endpoints)
	}
	// Re-normalizing must not invent a group or change the digest, so an
	// upgraded binary reads an old v1 document unchanged.
	again, err := Normalize(normalized)
	if err != nil || Digest(again) != legacyDigest {
		t.Fatalf("legacy manifest is not stable: %v", err)
	}

	grouped := Manifest{Version: 1, Revision: 4, Services: map[string]Service{
		"a": {
			Command: []string{"/bin/true"},
			Listen:  "127.0.0.1:0",
			ListenGroup: &ListenGroup{Name: "web", Endpoints: []Endpoint{
				{Name: "primary", Listen: "127.0.0.1:0"},
				{Name: "admin", Listen: "127.0.0.1:0"},
			}},
		},
	}}
	normalized, err = Normalize(grouped)
	if err != nil {
		t.Fatal(err)
	}
	if normalized.Services["a"].Group() != "web" {
		t.Fatalf("group = %q", normalized.Services["a"].Group())
	}
	if got := normalized.Services["a"].ListenerEndpoints(); len(got) != 2 || got[1].Name != "admin" {
		t.Fatalf("grouped endpoints = %+v", got)
	}

	for description, mutate := range map[string]func(*Manifest){
		"first endpoint differs from listen": func(m *Manifest) {
			service := m.Services["a"]
			service.Listen = "127.0.0.1:9000"
			m.Services["a"] = service
		},
		"repeated endpoint": func(m *Manifest) {
			service := m.Services["a"]
			service.ListenGroup.Endpoints[1].Name = "primary"
			m.Services["a"] = service
		},
		"fixed duplicate across endpoints": func(m *Manifest) {
			service := m.Services["a"]
			service.ListenGroup.Endpoints[1].Listen = "127.0.0.1:9001"
			m.Services["a"] = service
			m.Services["b"] = Service{Command: []string{"/bin/true"}, Listen: "127.0.0.1:9001"}
		},
	} {
		candidate := *cloneManifest(grouped)
		mutate(&candidate)
		if _, err := Normalize(candidate); err == nil {
			t.Errorf("accepted invalid group: %s", description)
		}
	}
}

func cloneManifest(input Manifest) *Manifest {
	out := Manifest{Version: input.Version, Revision: input.Revision, Services: make(map[string]Service, len(input.Services))}
	for name, service := range input.Services {
		service.Command = append([]string(nil), service.Command...)
		if service.ListenGroup != nil {
			group := *service.ListenGroup
			group.Endpoints = append([]Endpoint(nil), group.Endpoints...)
			service.ListenGroup = &group
		}
		out.Services[name] = service
	}
	return &out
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
